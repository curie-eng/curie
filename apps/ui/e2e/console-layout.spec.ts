import { expect, test, type Locator, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Measured layout at a desktop and a phone width: nothing a person must read or
// press may be clipped, overlap its neighbor, or push the page sideways.

const WIDTHS = [1440, 390, 320] as const;
const AGENT = { id: "ag-1", name: "acme-factory", channels: [{ kind: "github", address: "acme-corp/acme-bot", adapter: "github" }], created_at: "2026-12-01T00:00:00Z" };
const level = (n: number, name: string) => ({ level: n, name, description: `${name} level` });
const workType = (id: string, name: string, kind: "ci_workflow" | "label") => ({
  id, slug: id, name, objective: "o", acceptable_result: "r", admission_mode: "allow", admission_rule: "a",
  autonomy_override: kind === "ci_workflow" ? 3 : "inherit", question_policy: null, effective_question_policy: "",
  effective_autonomy: { level: 3, source: "override" }, updated_by: null, updated_at: null,
  triggers: [{ id: `t-${id}`, trigger_kind: kind, enabled: true, workflow_id: kind === "ci_workflow" ? 7 : null, repository: null }],
});
const TEAM = {
  id: "team-1", name: "Support", slug: "support", description: "", version: 1, policy_version: 1,
  default_autonomy_level: 2, default_question_policy: "", always_ask: "Unknown scope always asks.",
  levels: [level(0, "Off"), level(1, "Supervised"), level(2, "Guided"), level(3, "Trusted"), level(4, "Autonomous")],
  scopes: [], owners: [], members: [{ agent_id: AGENT.id, agent_name: AGENT.name }],
  work_types: [workType("ci", "Scheduled CI repair", "ci_workflow"), workType("issue", "Selected issue", "label")],
  answer_surfaces: ["console"], memory_scope_key: "team:team-1", updated_by: null, updated_at: null,
};
const APPROVAL = {
  id: "ap-1", agent_id: AGENT.id, conversation_id: "c", author: "U0EXAMPLE1", summary: "Allow the proposed repair.",
  display_summary: null, route: "managers", card_channel: null, status: "pending", expires_at: null, resolved_by: null,
  resolution_note: null, resolved_at: null, created_at: "2026-12-01T00:00:00",
};

async function open(page: Page, width: number, nav: string, teams: unknown[] = [TEAM]) {
  await page.setViewportSize({ width, height: 900 });
  await stubConsoleSession(page);
  const json = (body: unknown) => ({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
  await page.route(/\/api\/coworker-teams(?:\?.*)?$/, (route) => route.fulfill(json({ items: teams })));
  await page.route(/\/api\/agents(?:\?.*)?$/, (route) => route.fulfill(json([AGENT])));
  await page.route(/\/api\/approvals(?:\?.*)?$/, (route) => route.fulfill(json([APPROVAL])));
  await page.goto("/?api=1");
  await page.getByRole("navigation").getByRole("button", { name: nav, exact: true }).click();
}

const sideways = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);

async function box(locator: Locator) {
  const found = await locator.boundingBox();
  expect(found).not.toBeNull();
  return found!;
}

for (const width of WIDTHS) {
  test(`every autonomy level can be seen and pressed at ${width}px`, async ({ page }) => {
    await open(page, width, "Autonomy");
    const dials = page.getByRole("group", { name: /^(Scheduled CI repair|Selected issue) autonomy$/ });
    await expect(dials).toHaveCount(2);
    for (const dial of await dials.all()) {
      const frame = await box(dial);
      const row = await box(dial.locator(".."));
      expect(frame.x + frame.width, "the dial stays in its row").toBeLessThanOrEqual(row.x + row.width + 0.5);
      const last = await box(dial.getByRole("button").last());
      expect(last.x + last.width, "level 4 is not cut off").toBeLessThanOrEqual(frame.x + frame.width + 0.5);
    }
    await dials.nth(1).getByRole("button", { name: "Selected issue autonomy: Autonomous" }).click();
    await expect(page.getByText("Unsaved preview.")).toBeVisible();

    await page.getByRole("button", { name: "Scheduled CI repair →" }).click();
    const layers = page.getByTestId("team-autonomy-decision-table").locator(":scope > div");
    await expect(layers).toHaveCount(4);
    for (const layer of await layers.all()) {
      const parts = await Promise.all((await layer.locator(":scope > *").all()).map(box));
      for (const [i, a] of parts.entries()) {
        for (const b of parts.slice(i + 1)) {
          const apart = a.x + a.width <= b.x + 0.5 || b.x + b.width <= a.x + 0.5 || a.y + a.height <= b.y + 0.5 || b.y + b.height <= a.y + 0.5;
          expect(apart, "the decision text does not overlap").toBe(true);
        }
      }
    }
    expect(await sideways(page)).toBeLessThanOrEqual(0);
  });

  test(`Team setup does not scroll sideways at ${width}px`, async ({ page }) => {
    await open(page, width, "Team setup");
    await expect(page.getByTestId("team-routing")).toBeVisible();
    expect(await sideways(page)).toBeLessThanOrEqual(0);
  });
}

test("the approvals header sits over its own columns", async ({ page }) => {
  await open(page, 1440, "Approvals");
  const summary = await box(page.getByTestId("approval-summary"));
  const author = await box(page.getByText("U0EXAMPLE1", { exact: true }));
  expect(Math.abs((await box(page.getByText("Summary", { exact: true }))).x - summary.x)).toBeLessThanOrEqual(1);
  expect(Math.abs((await box(page.getByText("Author", { exact: true }))).x - author.x)).toBeLessThanOrEqual(1);
});

test("a phone shows an approval's status and age without overlap", async ({ page }) => {
  await open(page, 390, "Approvals");
  const row = page.getByRole("button", { name: /Allow the proposed repair/ });
  await expect(row).toBeVisible();
  const parts = await Promise.all((await row.locator(":scope > div:visible").all()).map(box));
  expect(parts).toHaveLength(3);
  for (const [i, part] of parts.slice(1).entries()) expect(part.x).toBeGreaterThanOrEqual(parts[i].x + parts[i].width);
  await expect(row.getByText("pending")).toBeInViewport();
  expect(await sideways(page)).toBeLessThanOrEqual(0);
});

test("the version list fits a phone, active chip included", async ({ page }) => {
  const json = (body: unknown) => ({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
  const version = (id: string, label: string) => ({ id, agent_id: AGENT.id, version_label: label, bundle_ref: "r", bundle_sha256: "s", commit_sha: null, created_by: "example", created_at: "2026-12-01T00:00:00Z" });
  await page.route("**/api/agents/*/versions", (route) => route.fulfill(json([version("v1", "0.1.0-1798763481"), version("v2", "0.1.1")])));
  await page.route("**/api/deployments*", (route) => route.fulfill(json([{ id: "d1", agent_id: AGENT.id, version_id: "v1", environment: "prod", commit_sha: null, status: "active", deployed_at: "2026-12-02T00:00:00Z" }])));
  await open(page, 390, "Co-workers");
  await page.getByRole("button", { name: "Inspect acme-factory" }).click();
  await page.getByRole("button", { name: "Versions", exact: true }).click();
  const row = page.getByTestId("version-row").filter({ hasText: "0.1.0-1798763481" });
  const chip = await box(row.getByText("active", { exact: true }).first());
  const status = await box(row.getByTestId("version-status").locator(".."));
  expect(chip.x + chip.width, "the chip stays in its own column").toBeLessThanOrEqual(status.x);
  expect(await sideways(page)).toBeLessThanOrEqual(0);
});

test("the overview without a team fits a phone", async ({ page }) => {
  await open(page, 390, "Overview", []);
  await expect(page.getByText("Recent activity")).toBeVisible();
  const cards = await Promise.all((await page.locator(".app-main").getByText("Co-workers", { exact: true }).all()).map(box));
  for (const card of cards) expect(card.x + card.width).toBeLessThanOrEqual(390);
  expect(await sideways(page)).toBeLessThanOrEqual(0);
});
