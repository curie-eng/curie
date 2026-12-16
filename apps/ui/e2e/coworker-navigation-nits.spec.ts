import { expect, test, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

const AGENTS = [
  { id: "ag-1", name: "builder", channels: [{ kind: "slack", address: "C0123ABCD" }], created_at: "2026-12-01T00:00:00Z" },
  { id: "ag-2", name: "unassigned-worker", channels: [], created_at: "2026-12-01T00:00:00Z" },
  { id: "ag-3", name: "operations-worker", channels: [], created_at: "2026-12-01T00:00:00Z" },
];
const team = (id: string, name: string, members: { agent_id: string; agent_name: string }[]) => ({
  id, name, slug: name.toLowerCase().replaceAll(" ", "-"), description: "", version: 1, policy_version: 1,
  default_autonomy_level: 1, scopes: [], owners: [], members, work_types: [],
  answer_surfaces: ["console"], memory_scope_key: `team:${id}`,
});
const TEAMS = [team("team-1", "Software Development", [{ agent_id: "ag-1", agent_name: "builder" }]), team("team-2", "Product Operations", [{ agent_id: "ag-3", agent_name: "operations-worker" }])];
const json = (status: number, body: unknown) => ({ status, contentType: "application/json", body: JSON.stringify(body) });

async function stub(page: Page, options: { teams?: typeof TEAMS; teamError?: boolean } = {}) {
  await stubConsoleSession(page);
  await page.route(/\/api\/coworker-teams(?:\?.*)?$/, (route) =>
    route.fulfill(options.teamError ? json(503, { detail: "Team service unavailable" }) : json(200, { items: options.teams ?? TEAMS })));
  await page.route(/\/api\/agents(?:\?.*)?$/, (route) => route.fulfill(json(200, AGENTS)));
  await page.route(/\/api\/agents\/[^/]+\/versions(?:\?.*)?$/, (route) => route.fulfill(json(200, [])));
  await page.route(/\/api\/deployments(?:\?.*)?$/, (route) => route.fulfill(json(200, [])));
}

test("unassigned co-workers can be opened and managed without a directory shortcut", async ({ page }) => {
  await stub(page);
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: /^Co-workers/ }).click();
  await page.getByRole("tab", { name: "Unassigned 1" }).click();
  await expect(page.getByRole("heading", { name: "Unassigned co-workers" })).toBeVisible();
  await expect(page.getByTestId("section-eyebrow")).toHaveText("Installation · Co-workers");
  await expect(page.getByTestId("team-eyebrow")).toHaveCount(0);
  await expect(page.getByText("operations-worker")).toHaveCount(0);
  await page.getByRole("button", { name: "Open unassigned-worker" }).click();
  await expect(page.getByRole("heading", { name: "unassigned-worker", exact: true })).toBeVisible();
  await expect(page.getByText("Not assigned to a team")).toBeVisible();
  await expect(page.getByRole("button", { name: "Delete co-worker" })).toBeVisible();
  await page.getByRole("button", { name: "Versions" }).click();
  await expect(page.getByTestId("coworker-detail")).toBeVisible();
  await page.getByRole("button", { name: "Cost", exact: true }).click();
  await expect(page.getByTestId("coworker-detail")).toBeVisible();
  await page.getByRole("button", { name: "← All co-workers" }).click();
  await expect(page.getByRole("tab", { name: "Unassigned 1" })).toHaveAttribute("aria-selected", "true");
});

test("agents remain reachable before the first team is created", async ({ page }) => {
  await stub(page, { teams: [] });
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: /^Co-workers/ }).click();
  await expect(page.getByRole("heading", { name: "Unassigned co-workers" })).toBeVisible();
  await page.getByRole("button", { name: "Open unassigned-worker" }).click();
  await expect(page.getByRole("heading", { name: "unassigned-worker", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "Delete co-worker" })).toBeVisible();
});

test("phone layout exposes deployment and channels without horizontal scrolling", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stub(page);
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: /^Co-workers/ }).click();
  const card = page.getByRole("button", { name: "Inspect builder" });
  await expect(card).toBeVisible();
  await expect(card).toContainText("Deployed version");
  await expect(card).toContainText("Channels");
  await expect(card).toContainText("Slack");
  expect(await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)).toBeLessThanOrEqual(0);
});

test("team and co-worker selection survive reload, Back, and Forward", async ({ page }) => {
  await stub(page);
  await page.goto("/?api=1");
  await page.getByLabel("AI co-worker team").selectOption("team-2");
  await expect(page).toHaveURL(/team=team-2/);
  await page.getByRole("navigation").getByRole("button", { name: /^Co-workers/ }).click();
  await page.getByRole("button", { name: "Open operations-worker" }).click();
  await expect(page).toHaveURL(/coworker=ag-3/);
  await page.reload();
  await expect(page.getByRole("heading", { name: "operations-worker", exact: true })).toBeVisible();
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("team-2");
  await page.goBack();
  await expect(page.getByRole("tab", { name: "This team 1" })).toHaveAttribute("aria-selected", "true");
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("team-2");
  await page.goBack();
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("team-2");
  await page.goBack();
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("team-1");
  await page.goForward();
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("team-2");
  await page.goForward();
  await page.goForward();
  await expect(page.getByRole("heading", { name: "operations-worker", exact: true })).toBeVisible();
});

test("Unassigned is installation-wide and survives reload and Back", async ({ page }) => {
  await stub(page);
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: /^Co-workers/ }).click();
  await expect(page.getByRole("tab", { name: "This team 1" })).toHaveAttribute("aria-selected", "true");
  await page.getByRole("tab", { name: "This team 1" }).focus();
  await page.keyboard.press("ArrowRight");
  await expect(page).toHaveURL(/coworkerScope=unassigned/);
  await expect(page.getByText("operations-worker")).toHaveCount(0);
  await page.reload();
  await expect(page.getByRole("tab", { name: "Unassigned 1" })).toHaveAttribute("aria-selected", "true");
  await page.goBack();
  await expect(page.getByRole("tab", { name: "This team 1" })).toHaveAttribute("aria-selected", "true");
});

test("team API failure is shown as an error rather than an empty installation", async ({ page }) => {
  await stub(page, { teamError: true });
  await page.goto("/?api=1");
  await expect(page.getByLabel("AI co-worker team")).toHaveValue("");
  await expect(page.getByRole("option", { name: "Could not load teams" })).toBeAttached({ timeout: 15000 });
  await expect(page.getByText(/Could not load co-worker teams/)).toBeVisible();
  await expect(page.getByText("Welcome to Curie")).toHaveCount(0);
});

test("empty Team setup points to its creation form", async ({ page }) => {
  await stub(page, { teams: [] });
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: "Team setup" }).click();
  await expect(page.getByText("Create your first co-worker team using the form above.")).toBeVisible();
  await expect(page.getByText("Create one in Team setup.")).toHaveCount(0);
});
