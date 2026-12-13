import { expect, test, type Page } from "@playwright/test";

// Live-backend E2E for Team setup, Scope tab (ADR 0307, section 6): a team is
// created through the API, the Scope tab adds a repository and a tracker, and the
// readback shows the version moved. A second write from the stale form proves the
// 409 path: the banner shows and the form takes the server's current team. Signs
// in the way wire.spec.ts does (a login code minted with the platform key). Run as
// apps/ui/CLAUDE.md documents:
//   PW_INTEGRATION=1 CURIE_API_TARGET=<api url> pnpm exec playwright test --project=integration e2e/integration/team-setup-scope.spec.ts

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, {
    ...init,
    headers: { "X-API-Key": API_KEY, "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });

interface TeamReadback {
  id: string;
  version: number;
  name: string;
  description: string;
  scopes: { resource_kind: string; provider_kind: string; external_id: string }[];
}

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    body: JSON.stringify({ subject: "team-setup-scope@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

async function createTeam(): Promise<TeamReadback> {
  const stamp = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
  const resp = await api("/coworker-teams", {
    method: "POST",
    body: JSON.stringify({ slug: `scope-${stamp}`, name: `Scope team ${stamp}` }),
  });
  expect(resp.status, "create the team").toBe(201);
  return (await resp.json()) as TeamReadback;
}

async function readTeam(id: string): Promise<TeamReadback> {
  const resp = await api(`/coworker-teams/${id}`);
  expect(resp.status, "read the team").toBe(200);
  return (await resp.json()) as TeamReadback;
}

async function openTeam(page: Page, team: TeamReadback) {
  await page.getByRole("navigation").getByText("Team setup", { exact: true }).click();
  await expect(page.getByTestId("team-select")).toBeVisible({ timeout: 30_000 });
  await page.getByTestId("team-select").selectOption({ label: team.name });
  await expect(page.getByTestId("team-name")).toHaveValue(team.name);
}

test("the Scope tab saves a repository and a tracker, and a stale save shows the conflict banner", async ({ page }) => {
  const team = await createTeam();
  await signIn(page);
  await openTeam(page, team);
  await expect(page.getByTestId("team-version")).toContainText(`Version ${team.version}`);

  await page.getByTestId("scope-provider").fill("github");
  await page.getByTestId("scope-external-id").fill("acme/widgets");
  await page.getByTestId("scope-add").click();
  await page.getByTestId("scope-kind").selectOption("tracker");
  await page.getByTestId("scope-provider").fill("jira");
  await page.getByTestId("scope-external-id").fill("WID");
  await page.getByTestId("scope-add").click();
  await expect(page.getByTestId("team-scope-row")).toHaveCount(2);

  await page.getByTestId("team-scope-save").click();
  await expect(page.getByTestId("team-version")).toContainText(`Version ${team.version + 1}`, { timeout: 15_000 });
  const saved = await readTeam(team.id);
  expect(saved.version).toBe(team.version + 1);
  expect(saved.scopes.map((s) => [s.resource_kind, s.provider_kind, s.external_id]).sort()).toEqual([
    ["repository", "github", "acme/widgets"],
    ["tracker", "jira", "WID"],
  ]);
  await expect(page.getByTestId("team-conflict-banner")).toHaveCount(0);

  // A write from outside moves the team on; the form on screen is now stale.
  const outOfBand = await api(`/coworker-teams/${team.id}`, {
    method: "PATCH",
    body: JSON.stringify({ expected_version: saved.version, description: "changed out of band" }),
  });
  expect(outOfBand.status, "out-of-band patch").toBe(200);
  const current = await readTeam(team.id);
  expect(current.version).toBe(saved.version + 1);

  await page.getByTestId("team-name").fill(`${team.name} edited`);
  await page.getByTestId("team-scope-save").click();

  await expect(page.getByTestId("team-conflict-banner")).toBeVisible({ timeout: 15_000 });
  await expect(page.getByTestId("team-description")).toHaveValue("changed out of band");
  await expect(page.getByTestId("team-name")).toHaveValue(team.name);
  await expect(page.getByTestId("team-version")).toContainText(`Version ${current.version}`);
  expect((await readTeam(team.id)).name, "the stale write changed nothing").toBe(team.name);
});
