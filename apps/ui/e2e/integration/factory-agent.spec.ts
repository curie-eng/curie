import { expect, test, type Page } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

// Live-backend E2E for #6203: the Factory Agent tab against a real API seeded by
// seed_factory.py. Signs in the way wire.spec.ts does (a login code minted with
// the platform key). Run as apps/ui/CLAUDE.md documents:
//   PW_INTEGRATION=1 CURIE_API_TARGET=<api url> pnpm exec playwright test --project=integration e2e/integration/factory-agent.spec.ts

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";
const REPO_ROOT = resolve(process.cwd(), "../..");

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, { ...init, headers: { "X-API-Key": API_KEY, ...(init?.headers ?? {}) } });

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ subject: "factory-agent@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

test("the Agent tab lists the seeded subagents and skills and the agent's model", async ({ page }) => {
  const out = execFileSync("uv", ["run", "python", "apps/ui/e2e/integration/seed_factory.py"], {
    cwd: REPO_ROOT,
    encoding: "utf8",
  });
  const { agent_id } = JSON.parse(out.trim().split("\n").pop()!);

  const model = "claude-sonnet-5-5";
  const patched = await api(`/agents/${agent_id}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model }),
  });
  expect(patched.status, "set the agent model").toBe(200);

  await signIn(page);
  await page.getByRole("navigation").getByText("Coworker", { exact: true }).click();
  await page.getByRole("button", { name: "Agent", exact: true }).last().click();

  await expect(page.getByTestId("factory-agent-model")).toHaveText(new RegExp(model), { timeout: 30_000 });
  await expect(page.getByTestId("factory-agent-subagents")).toHaveText(/2/);
  await expect(page.getByTestId("factory-agent-skills")).toHaveText(/2/);
  const files = page.getByTestId("factory-agent-file");
  for (const name of ["planner.md", "reviewer.md"]) await expect(files.filter({ hasText: name })).toHaveCount(1);
  await expect(files.filter({ hasText: "SKILL.md" })).toHaveCount(2);
});
