import { execFileSync } from "node:child_process";
import { resolve } from "node:path";
import { expect, test, type Page } from "@playwright/test";

// Live-backend E2E for #6202 against data seeded by seed_factory.py: origin
// chips and the waiting strip's ask link on Overview, answering the pending
// decision from Work items, and On its own with Pause and Resume. Needs the API
// (CURIE_API_TARGET) on a migrated database and the platform key (CURIE_API_KEY,
// default the dev key). Signs in the way wire.spec.ts does, with a login code.
//
// The seeded selected item is still running, so the API does not list it as
// awaiting approval; the strip only lists that state. The spec rewrites that one
// field of the list response and leaves the item detail, which carries the
// decision link under test, to the real API. Answering the decision needs a
// principal session with a linked GitHub identity and a code host, none of which
// the seed provides, so that step asserts the real refusal.

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";
const REPO_ROOT = resolve(process.cwd(), "../..");
const COMMENT_ID = "77001";

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, { ...init, headers: { "X-API-Key": API_KEY, ...(init?.headers ?? {}) } });

type Seed = { agent_id: string; selected_work_item_id: string; scheduled_work_item_id: string };

function seed(): Seed {
  const out = execFileSync("uv", ["run", "python", "apps/ui/e2e/integration/seed_factory.py"], {
    cwd: REPO_ROOT,
    encoding: "utf8",
  });
  return JSON.parse(out.trim().split("\n").pop()!) as Seed;
}

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ subject: "factory-admin@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

async function hookPaused(agentId: string, name: string): Promise<boolean> {
  const body = await (await api(`/schedules?agent=${agentId}`)).json();
  const hook = body.schedules[0].hooks.find((h: { name: string }) => h.name === name);
  return hook.paused;
}

test("Factory shows origins, the ask link, an answerable decision and the routines", async ({ page }) => {
  const ids = seed();
  await page.route(/\/api\/work-items(\?.*)?$/, async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    for (const item of body.items) if (item.id === ids.selected_work_item_id) item.state = "awaiting_approval";
    await route.fulfill({ response, json: body });
  });

  await signIn(page);
  await page.getByRole("navigation").getByText("Factory", { exact: true }).click();
  const picker = page.getByLabel("Agent");
  if (await picker.count()) await picker.selectOption(ids.agent_id);

  // Overview: the origin chips and the link to the ask.
  const lines = page.getByTestId("factory-line");
  await expect(lines.filter({ hasText: "#102" })).toContainText("CI", { timeout: 30_000 });
  await expect(lines.filter({ hasText: "#101" }).first()).toContainText("labelled");
  const ask = page.getByTestId("factory-waiting").getByRole("link", { name: "open the ask on GitHub" });
  await expect(ask).toBeVisible();
  expect(await ask.getAttribute("href")).toMatch(new RegExp(`#issuecomment-${COMMENT_ID}$`));

  // Work items: the console sends the answer to the real decision route. A
  // login-code session is not a principal session with a linked GitHub identity,
  // which the route requires, so the API refuses it and the decision stays open.
  await page.getByRole("button", { name: "Work items", exact: true }).last().click();
  await page.getByTestId("work-item-row").filter({ hasText: "#101" }).click();
  const answered = page.waitForResponse(
    (r) => r.url().includes(`/work-items/${ids.selected_work_item_id}/decision`) && r.request().method() === "POST",
  );
  await page.getByTestId("work-item-decision-once").click();
  expect((await answered).status()).toBe(401);
  const detail = await (await api(`/work-items/${ids.selected_work_item_id}`)).json();
  expect(detail.decision.state).toBe("outstanding");

  // On its own: the seeded workflow with its CI-found item, and two routines.
  await page.getByRole("button", { name: "On its own", exact: true }).last().click();
  const workflow = page.getByTestId("on-its-own-workflow");
  await expect(workflow).toHaveCount(1);
  await expect(workflow).toContainText("#102");
  await expect(page.getByTestId("on-its-own-routine")).toHaveCount(2);

  await page.getByTestId("on-its-own-toggle-nightly").click();
  await expect.poll(() => hookPaused(ids.agent_id, "nightly")).toBe(true);
  await expect(page.getByTestId("on-its-own-toggle-nightly")).toHaveText("Resume");
  await page.getByTestId("on-its-own-toggle-nightly").click();
  await expect.poll(() => hookPaused(ids.agent_id, "nightly")).toBe(false);
  await expect(page.getByTestId("on-its-own-toggle-nightly")).toHaveText("Pause");
});
