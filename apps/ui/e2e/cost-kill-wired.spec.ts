import { openAllAgentCosts } from "./support/consoleNavigation";
import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";
import { stubCoworkerTeam } from "./support/coworkerTeam";

// Wired Cost view + kill switch (L1) in the stackless suite: the app runs in
// ?api=1 mode with the L1 endpoints stubbed via route interception (mutable
// state so PUT/POST transitions are reflected on refetch). No backend needed.

// The console sits behind the login gate (#1047): sign this spec in.
test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const AGENT = { id: "a1", name: "deal-desk", channels: [{ kind: "slack", address: "#revenue-ops" }], created_at: "2026-07-01T00:00:00Z" };

interface StubState {
  cost: { start: string; end: string; total_usd: number; cost_known?: boolean; unpriced_models?: string[]; points: { ts: string; value: number }[] };
  budget: { max_usd_per_run?: number | null; max_usd_per_day: number | null; max_output_tokens_per_run: number | null };
  killed: boolean;
  budgetPutStatus: number; // 200 or 422
  budgetPatch: boolean;
  budgetWrites: { method: string; sent: unknown }[];
  config: Record<string, unknown>;
}

function json(status: number, body: unknown) {
  return { status, contentType: "application/json", body: JSON.stringify(body) };
}

async function stubL1(page: Page, override: Partial<StubState> = {}) {
  const state: StubState = {
    cost: {
      start: "2026-06-28",
      end: "2026-07-05",
      total_usd: 12.34,
      points: [
        { ts: "2026-07-03", value: 4.0 },
        { ts: "2026-07-04", value: 3.34 },
        { ts: "2026-07-05", value: 5.0 },
      ],
    },
    budget: { max_usd_per_run: 25, max_usd_per_day: 25, max_output_tokens_per_run: 4096 },
    killed: false,
    budgetPutStatus: 200,
    budgetPatch: true,
    budgetWrites: [],
    config: { org_name: "Curie", default_model: null },
    ...override,
  };

  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route("**/api/agents/*/cost*", (route) => route.fulfill(json(200, state.cost)));
  await page.route("**/api/agents/*/budget", async (route) => {
    const method = route.request().method();
    // An API from before PATCH has only the whole replacement.
    if (method === "PATCH" && !state.budgetPatch) return route.fulfill(json(405, { detail: "Method Not Allowed" }));
    if (method === "PUT" || method === "PATCH") {
      if (state.budgetPutStatus === 422) {
        return route.fulfill(
          json(422, { detail: [{ loc: ["body", "max_usd_per_day"], msg: "Input should be greater than 0", type: "greater_than" }] }),
        );
      }
      const sent = JSON.parse(route.request().postData() ?? "{}");
      state.budgetWrites.push({ method, sent });
      const unset = { max_usd_per_day: null, max_output_tokens_per_run: null };
      const { max_usd_per_day, max_output_tokens_per_run } = { ...(method === "PATCH" ? state.budget : unset), ...sent };
      // An API with the new name answers with both, one from before it never does.
      const named = "max_usd_per_run" in state.budget ? { max_usd_per_run: max_usd_per_day } : {};
      state.budget = { ...named, max_usd_per_day, max_output_tokens_per_run };
      return route.fulfill(json(200, state.budget));
    }
    return route.fulfill(json(200, state.budget));
  });
  await page.route("**/api/config", (route) => route.fulfill(json(200, state.config)));
  await page.route("**/api/agents/*/kill", (route) => {
    if (route.request().method() === "POST") state.killed = true;
    return route.fulfill(json(200, { killed: state.killed }));
  });
  await page.route("**/api/agents/*/resume", (route) => {
    state.killed = false;
    return route.fulfill(json(200, { killed: false }));
  });
  return state;
}

async function openCost(page: Page) {
  await page.goto("/?state=3&api=1");
  await openAllAgentCosts(page);
}

test("Cost view renders total, chart, and budget from the API", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await expect(page.getByTestId("cost-total")).toHaveText("$12.34");
  await expect(page.getByTestId("cost-chart")).toBeVisible();
  const budget = page.getByTestId("budget-display");
  await expect(budget).toContainText("$25");
  await expect(budget).toContainText("4096");
  await expect(budget).toContainText("Max $ per run (estimate)");
  await expect(page.getByTestId("budget-hint")).toHaveText(
    "A run is one start: a new ticket, a CI fix or a follow-up message. Each one counts from zero.",
  );
  // No total per day exists, so nothing may say so.
  await expect(page.locator("body")).not.toContainText("/day");
});

test("a co-worker's Cost tab uses that agent's cost and budget endpoints", async ({ page }) => {
  await stubL1(page);
  await stubCoworkerTeam(page, AGENT);
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: "Co-workers" }).click();
  await page.getByRole("button", { name: "Open deal-desk" }).click();
  await page.locator(".app-main").getByRole("button", { name: "Cost", exact: true }).click();
  await expect(page.getByTestId("cost-agent-select")).toHaveCount(0);
  await expect(page.getByTestId("cost-total")).toHaveText("$12.34");
  await expect(page.getByTestId("budget-display")).toContainText("$25");
  await expect(page.getByTestId("kill-panel")).toHaveAttribute("data-killed", "false");
});

test("Cost view shows an honest empty state for a zero series", async ({ page }) => {
  await stubL1(page, { cost: { start: "s", end: "e", total_usd: 0, points: [{ ts: "2026-07-05", value: 0 }] } });
  await openCost(page);
  await expect(page.getByTestId("cost-total")).toHaveText("$0.00");
  await expect(page.getByText(/No spend recorded/)).toBeVisible();
});

test("unpriced usage is not shown as zero cost", async ({ page }) => {
  await stubL1(page, { cost: { start: "s", end: "e", total_usd: 0, cost_known: false, points: [{ ts: "2026-07-05", value: 0 }] } });
  await openCost(page);
  await expect(page.getByTestId("cost-unknown")).toHaveText("Cost unavailable");
  await expect(page.getByText(/model price was unavailable/)).toBeVisible();
  await expect(page.getByTestId("cost-total")).toHaveCount(0);
});

test("a total that misses an unpriced model is a lower bound", async ({ page }) => {
  const points = [{ ts: "2026-07-05", value: 1.5 }];
  const state = await stubL1(page, { cost: { start: "s", end: "e", total_usd: 1.5, unpriced_models: ["acme-large"], points } });
  await openCost(page);
  await expect(page.getByTestId("cost-total")).toHaveText("At least $1.50");
  await expect(page.getByTestId("cost-unpriced")).toHaveText("The total leaves out acme-large, because there is no price for it.");

  state.cost = { ...state.cost, unpriced_models: [] };
  await page.getByRole("button", { name: "Refresh cost" }).click();
  await expect(page.getByTestId("cost-total")).toHaveText("$1.50");
  await expect(page.getByTestId("cost-unpriced")).toHaveCount(0);
});

test("cost can request a wider period and refresh from the API", async ({ page }) => {
  const requests: string[] = [];
  page.on("request", (request) => {
    if (/\/api\/agents\/a1\/cost(?:\?|$)/.test(request.url())) requests.push(request.url());
  });
  await stubL1(page);
  await openCost(page);
  await expect(page.getByTestId("cost-total")).toHaveText("$12.34");
  await page.getByLabel("Cost period").selectOption("30");
  await expect.poll(() => requests.length).toBeGreaterThanOrEqual(2);
  const start = new URL(requests.at(-1)!).searchParams.get("start");
  expect(start).not.toBeNull();
  expect((Date.now() - Date.parse(start!)) / 86_400_000).toBeGreaterThan(29);
  expect((Date.now() - Date.parse(start!)) / 86_400_000).toBeLessThan(31);
  await page.getByRole("button", { name: "Refresh cost" }).click();
  await expect.poll(() => requests.length).toBeGreaterThanOrEqual(3);
});

test("Refresh cost shows progress until the refetch completes", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await expect(page.getByTestId("cost-total")).toHaveText("$12.34");
  await page.route("**/api/agents/*/cost*", async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 400));
    await route.fulfill(json(200, { start: "2026-06-28", end: "2026-07-05", total_usd: 14.56, points: [] }));
  });
  await page.getByRole("button", { name: "Refresh cost" }).click();
  await expect(page.getByRole("button", { name: "Refreshing…" })).toBeDisabled();
  await expect(page.getByTestId("cost-total")).toHaveText("$14.56");
  await expect(page.getByRole("button", { name: "Refresh cost" })).toBeEnabled();
});

test("budget edit round-trips to the API", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  await page.getByTestId("budget-usd").fill("50");
  await page.getByTestId("budget-tokens").fill("8192");
  await page.getByRole("button", { name: "Save budget" }).click();
  const budget = page.getByTestId("budget-display");
  await expect(budget).toContainText("$50");
  await expect(budget).toContainText("8192");
});

test("saving one limit keeps what another person just saved in the other", async ({ page }) => {
  const state = await stubL1(page);
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  // Meanwhile another person changes the USD limit.
  state.budget = { ...state.budget, max_usd_per_run: 40, max_usd_per_day: 40 };
  await page.getByTestId("budget-tokens").fill("8192");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-display")).toContainText("8192");
  await expect(page.getByTestId("budget-display")).toContainText("$40");
  expect(state.budgetWrites).toEqual([{ method: "PATCH", sent: { max_output_tokens_per_run: 8192 } }]);
});

test("clearing a limit sets the platform default", async ({ page }) => {
  const state = await stubL1(page);
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  await page.getByTestId("budget-usd").fill("");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-display")).toContainText("platform default");
  expect(state.budgetWrites).toEqual([{ method: "PATCH", sent: { max_usd_per_day: null } }]);
});

test("an API before PATCH gets the whole budget, so no limit is cleared", async ({ page }) => {
  const state = await stubL1(page, { budgetPatch: false, budget: { max_usd_per_day: 25, max_output_tokens_per_run: 4096 } });
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  state.budget = { ...state.budget, max_usd_per_day: 40 };
  await page.getByTestId("budget-tokens").fill("8192");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-display")).toContainText("8192");
  await expect(page.getByTestId("budget-display")).toContainText("$40");
  expect(state.budgetWrites).toEqual([{ method: "PUT", sent: { max_usd_per_day: 40, max_output_tokens_per_run: 8192 } }]);
});

test("an unset limit shows the platform default and its amount", async ({ page }) => {
  await stubL1(page, {
    budget: { max_usd_per_run: null, max_usd_per_day: null, max_output_tokens_per_run: null },
    config: { org_name: "Curie", default_max_usd_per_run: 10, default_max_output_tokens_per_run: 100000 },
  });
  await openCost(page);
  await expect(page.getByTestId("budget-display")).toContainText("$10 (platform default)");
  await expect(page.getByTestId("budget-display")).toContainText("100000 (platform default)");
  await page.getByRole("button", { name: "Edit" }).click();
  await expect(page.getByTestId("budget-usd")).toHaveValue("");
  await expect(page.getByTestId("budget-usd")).toHaveAttribute("placeholder", "$10 (platform default)");
});

test("an unset limit claims no amount the API does not know", async ({ page }) => {
  await stubL1(page, { budget: { max_usd_per_run: null, max_usd_per_day: null, max_output_tokens_per_run: 4096 } });
  await openCost(page);
  await expect(page.getByTestId("budget-display")).toContainText("platform default");
  await expect(page.getByTestId("budget-display")).not.toContainText(/\$\d/);
});

test("budget rejects a non-positive value client-side", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  await page.getByTestId("budget-usd").fill("-5");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-error")).toContainText(/positive/i);
  // still editing (no round-trip happened)
  await expect(page.getByTestId("budget-form")).toBeVisible();
});

test("budget rejects a token limit the API cannot store", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  await page.getByTestId("budget-tokens").fill("2147483648");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-error")).toContainText("at most 2,147,483,647");
  await page.getByTestId("budget-tokens").fill("2147483647");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-display")).toContainText("2147483647");
});

test("budget rejects a malformed amount instead of truncating it", async ({ page }) => {
  // parseFloat("1,000") is 1 and parseFloat("25usd") is 25; the strict Number()
  // parse must reject the whole string rather than silently save a smaller cap.
  await stubL1(page);
  await openCost(page);
  for (const bad of ["1,000", "25usd"]) {
    await page.getByRole("button", { name: "Edit" }).click();
    await page.getByTestId("budget-usd").fill(bad);
    await page.getByRole("button", { name: "Save budget" }).click();
    await expect(page.getByTestId("budget-error")).toContainText(/positive/i);
    await expect(page.getByTestId("budget-form")).toBeVisible();
    await page.getByRole("button", { name: "Cancel" }).click();
  }
});

test("budget surfaces a server 422", async ({ page }) => {
  await stubL1(page, { budgetPutStatus: 422 });
  await openCost(page);
  await page.getByRole("button", { name: "Edit" }).click();
  await page.getByTestId("budget-usd").fill("25");
  await page.getByRole("button", { name: "Save budget" }).click();
  await expect(page.getByTestId("budget-error")).toContainText(/greater than 0/i);
});

test("kill switch confirms, kills, and resumes", async ({ page }) => {
  await stubL1(page);
  await openCost(page);
  await expect(page.getByTestId("kill-panel")).toHaveAttribute("data-killed", "false");

  // confirm-before-kill
  await page.getByRole("button", { name: "Kill agent" }).click();
  await expect(page.getByText("Stop the agent now?")).toBeVisible();
  await page.getByRole("button", { name: "Cancel" }).click();
  await expect(page.getByRole("button", { name: "Kill agent" })).toBeVisible();

  // kill for real
  await page.getByRole("button", { name: "Kill agent" }).click();
  await page.getByRole("button", { name: "Confirm kill" }).click();
  await expect(page.getByTestId("kill-panel")).toHaveAttribute("data-killed", "true");
  await expect(page.getByTestId("kill-status")).toHaveText("AGENT KILLED");

  // resume
  await page.getByRole("button", { name: "Resume agent" }).click();
  await expect(page.getByTestId("kill-panel")).toHaveAttribute("data-killed", "false");
});
