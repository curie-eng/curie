import { openDetailedWork } from "./support/consoleNavigation";
import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Coworker > Agent (#6203) in the stackless suite: agents, versions, deployments
// and bundle files are stubbed with real-shaped responses via route interception.

test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const json = (status: number, body: unknown) => ({ status, contentType: "application/json", body: JSON.stringify(body) });

const AGENT = {
  id: "ag-1",
  name: "factory",
  channels: [{ kind: "github", address: "acme/payments" }],
  model: "opus",
  reviewer_model: null,
  created_at: "2026-09-01T00:00:00Z",
};
const VERSION = { id: "v1", agent_id: "ag-1", version_label: "v1", bundle_ref: "r", bundle_sha256: "s", commit_sha: null, created_by: "ui", created_at: "2026-09-01T00:00:00Z" };
const DEPLOYMENT = { id: "d1", agent_id: "ag-1", version_id: "v1", environment: "prod", commit_sha: null, status: "active", deployed_at: "2026-09-01T00:00:00Z", workspace_enabled: false };

const fm = (name: string, extra = "") => `---\nname: ${name}\ndescription: Does ${name}\n${extra}---\nbody of ${name}\n`;
const LONG_LINE = "x".repeat(400);
const FILES = [
  { path: ".claude-plugin/plugin.json", content: `{"name":"factory","note":"${LONG_LINE}"}` },
  { path: "agents/reviewer.md", content: fm("reviewer", "model: sonnet\n") },
  { path: "agents/planner.md", content: fm("planner") },
  { path: "skills/triage/SKILL.md", content: fm("triage") },
  { path: "skills/verify/SKILL.md", content: fm("verify") },
];

async function stub(page: Page) {
  await page.route(/\/api\/agents(\?.*)?$/, (r) => r.fulfill(json(200, [AGENT])));
  await page.route(/\/api\/work-items(\?.*)?$/, (r) => r.fulfill(json(200, { items: [], limit: 200, truncated: false })));
  await page.route("**/api/agents/ag-1/versions", (r) => r.fulfill(json(200, [VERSION])));
  await page.route("**/api/deployments*", (r) => r.fulfill(json(200, [DEPLOYMENT])));
  await page.route("**/api/agents/ag-1/versions/v1/files*", (r) => r.fulfill(json(200, { files: FILES })));
}

async function openAgentTab(page: Page) {
  await page.goto("/?api=1");
  await openDetailedWork(page);
  await page.getByRole("button", { name: "Agent", exact: true }).last().click();
}

test("Agent tab shows model, counts, grouped paths, and a subagent's declared model", async ({ page }) => {
  await stub(page);
  await openAgentTab(page);
  await expect(page.getByTestId("factory-agent-model")).toHaveText(/opus/);
  await expect(page.getByTestId("factory-agent-reviewer")).toHaveText(/not set/);
  await expect(page.getByTestId("factory-agent-subagents")).toHaveText(/2/);
  await expect(page.getByTestId("factory-agent-skills")).toHaveText(/2/);
  await expect(page.getByTestId("factory-agent-group")).toHaveCount(3);
  await expect(page.getByTestId("factory-agent-path")).toHaveText(".claude-plugin/plugin.json");
  await page.getByTestId("factory-agent-file").filter({ hasText: "reviewer.md" }).click();
  await expect(page.getByTestId("factory-agent-text")).toContainText("body of reviewer");
  await expect(page.getByTestId("factory-agent-text")).toContainText("model: sonnet");
});

test("at 390px the explorer stacks and the page does not scroll sideways", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 900 });
  await stub(page);
  await openAgentTab(page);
  const list = page.getByTestId("factory-agent-group").first();
  const text = page.getByTestId("factory-agent-text");
  await expect(text).toBeVisible();
  const [a, b] = await Promise.all([list.boundingBox(), text.boundingBox()]);
  expect(b!.y).toBeGreaterThan(a!.y + a!.height - 1);
  const inner = await text.evaluate((el) => el.scrollWidth > el.clientWidth);
  expect(inner, "long line scrolls inside the file text").toBe(true);
  const fits = await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth);
  expect(fits).toBe(true);
});
