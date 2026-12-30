import { execFileSync } from "node:child_process";
import { resolve } from "node:path";
import { expect, test, request, type Page } from "@playwright/test";

// Live-backend E2E for #6201: an issue the GitHub stub admits shows up on
// Factory Overview and on the Work items tab after sign-in. It admits the issue
// the way github-link.spec.ts does (the label comes off, the issue reopens, the
// label goes back on) and signs in the way wire.spec.ts does (a login code
// minted with the platform key). Needs the API with the factory's poll intake
// pointed at the stub, and these variables:
//   CURIE_FACTORY_STUB_URL   base URL of the GitHub stub (HTTPS)
//   CURIE_API_TARGET         the API the preview proxies /api to
//   CURIE_API_KEY            the platform key (default: the dev key)
//   PW_INTEGRATION=1         selects the integration project

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";
const REPOSITORY = "acme-corp/acme-bot";
const ISSUE = process.env.CURIE_FACTORY_STUB_ISSUE ?? "3815";
const LABEL = process.env.CURIE_FACTORY_STUB_LABEL ?? "factory";

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Set ${name} for the Factory live fixture`);
  return value;
}

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, { ...init, headers: { "X-API-Key": API_KEY, ...(init?.headers ?? {}) } });

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ subject: "factory-one-place@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

test.use({ ignoreHTTPSErrors: true });

test("an issue the stub admits appears on Factory Overview and Work items", async ({ page }) => {
  const stubUrl = required("CURIE_FACTORY_STUB_URL");
  const name = `factory-one-place-${Date.now().toString(36)}`;
  const created = await api("/agents", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name, repo_full_name: REPOSITORY, channel: { kind: "github", address: REPOSITORY } }),
  });
  // One agent serves the repository; a rerun against the same stack reuses it.
  let agent: string;
  if (created.status === 409) {
    const agents: { id: string; channels?: { kind: string; address: string }[] }[] = await (await api("/agents")).json();
    const existing = agents.find((a) => a.channels?.some((c) => c.kind === "github" && c.address === REPOSITORY));
    expect(existing, "agent already bound to the repository").toBeTruthy();
    agent = existing!.id;
  } else {
    expect(created.status, "agent create").toBe(201);
    agent = (await created.json()).id;
  }

  const stub = await request.newContext({
    baseURL: stubUrl,
    ignoreHTTPSErrors: true,
    extraHTTPHeaders: { Authorization: "Bearer example-human-token" },
  });
  try {
    const removed = await stub.delete(`/api/v3/repos/${REPOSITORY}/issues/${ISSUE}/labels/${encodeURIComponent(LABEL)}`);
    expect(removed.status()).toBe(200);
    const opened = await stub.patch(`/api/v3/repos/${REPOSITORY}/issues/${ISSUE}`, { data: { state: "open" } });
    expect(opened.status()).toBe(200);
    const labelled = await stub.post(`/api/v3/repos/${REPOSITORY}/issues/${ISSUE}/labels`, { data: { labels: [LABEL] } });
    expect(labelled.status()).toBe(200);
  } finally {
    await stub.dispose();
  }

  await signIn(page);
  await expect
    .poll(
      async () => {
        const response = await page.request.get(`/api/work-items?agent_id=${encodeURIComponent(agent)}`);
        expect(response.status()).toBe(200);
        const body = await response.json();
        return body.items.some((item: { tracker: { issue_id: string } }) => item.tracker.issue_id === ISSUE);
      },
      { timeout: 90_000, intervals: [1_000] },
    )
    .toBe(true);

  await page.getByRole("navigation").getByText("Coworker", { exact: true }).click();
  await expect(page.getByRole("heading", { name: "Coworker", exact: true })).toBeVisible();
  // Overview places the admitted item on a card; the repository path and issue number name it.
  const ref = `${REPOSITORY}#${ISSUE}`;
  await expect(page.getByTestId("factory-card").filter({ hasText: ref })).toBeVisible({ timeout: 30_000 });

  await page.getByRole("button", { name: "Work items", exact: true }).click();
  await expect(page.getByTestId("work-item-row").filter({ hasText: ref })).toBeVisible();
});

// Against an API seeded by seed_factory.py (no GitHub stub needed): the page
// heading reads Coworker and the seeded work items list on the Work items tab.
test("a seeded API shows the Coworker heading and its work items", async ({ page }) => {
  const out = execFileSync("uv", ["run", "python", "apps/ui/e2e/integration/seed_factory.py"], {
    cwd: resolve(process.cwd(), "../.."),
    encoding: "utf8",
  });
  const seeded = JSON.parse(out.trim().split("\n").pop()!);
  expect(seeded.selected_work_item_id).toBeTruthy();

  await signIn(page);
  await page.getByRole("navigation").getByText("Coworker", { exact: true }).click();
  await expect(page.getByRole("heading", { name: "Coworker", exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Work items", exact: true }).click();
  await expect(page.getByTestId("work-item-row").first()).toBeVisible({ timeout: 30_000 });
});
