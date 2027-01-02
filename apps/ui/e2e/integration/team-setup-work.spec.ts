import { expect, test, type Page } from "@playwright/test";

// Live-backend E2E for Team setup > Work setup. A team is created through the API
// with the platform key, the console is signed in with a login code, and the whole
// path runs through the real routes: open Team setup, pick the team, open Work
// setup, create a work type with a trigger and an admission rule, set its autonomy
// to Off, and read the team back to see the work type at override 0 and the version
// bumped. A second test bumps the team out of band, saves from the stale panel and
// checks the conflict is shown and the panel shows the server's current state.
// Needs the API (CURIE_API_TARGET) on a migrated database, the platform key
// (CURIE_API_KEY, default the dev key) and PW_INTEGRATION=1.

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, {
    ...init,
    headers: { "X-API-Key": API_KEY, "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });

interface TeamReadback {
  id: string;
  name: string;
  version: number;
  description: string;
  default_autonomy_level: number;
  work_types: Array<{
    id: string;
    slug: string;
    name: string;
    autonomy_override: "inherit" | number;
    admission_rule: string;
    triggers: Array<{ trigger_kind: string; enabled: boolean }>;
  }>;
}

async function createTeam(label: string): Promise<TeamReadback> {
  const suffix = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
  const resp = await api("/coworker-teams", {
    method: "POST",
    body: JSON.stringify({ slug: `${label}-${suffix}`, name: `${label} ${suffix}` }),
  });
  expect(resp.status, "create team").toBe(201);
  return (await resp.json()) as TeamReadback;
}

async function readTeam(id: string): Promise<TeamReadback> {
  const resp = await api(`/coworker-teams/${id}`);
  expect(resp.status, "read team").toBe(200);
  return (await resp.json()) as TeamReadback;
}

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    body: JSON.stringify({ subject: "team-setup-work@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

async function openWorkSetup(page: Page, team: TeamReadback, tab: "Work types" | "Work intake" | "Policies" = "Work types") {
  await page.getByRole("navigation").getByRole("button", { name: "Team setup", exact: true }).click();
  // Several teams may exist on a shared stack: wait for the selector, then choose ours.
  await expect(page.getByTestId("team-select")).toBeVisible({ timeout: 30_000 });
  await page.getByTestId("team-select").selectOption({ label: team.name });
  await page.getByRole("button", { name: tab, exact: true }).click();
  await expect(page.getByTestId("team-work-setup")).toBeVisible({ timeout: 30_000 });
}

test("a work type is created through Work setup with a trigger, a rule and an Off override", async ({ page }) => {
  const team = await createTeam("work-setup");
  await signIn(page);
  await openWorkSetup(page, team, "Work types");
  await expect(page.getByTestId("team-work-version")).toHaveText(`version ${team.version}`);

  await page.getByTestId("team-work-add").click();
  await page.getByTestId("team-work-name").fill("Triage");
  await page.getByTestId("team-work-slug").fill("triage");
  await page.getByTestId("team-work-objective").fill("Sort new issues");
  await page.getByTestId("team-work-acceptable-result").fill("Every issue has an owner");
  await page.getByTestId("team-work-admission-rule").fill("Issues in scope");
  await page.getByTestId("team-work-override").selectOption("0");
  await expect(page.getByTestId("team-work-override-description")).not.toHaveText("");
  await page.getByTestId("team-work-save").click();

  const row = page.getByTestId("team-work-type-triage");
  await expect(row).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("team-work-not-admitted-triage")).toContainText("Off: matching signals are not admitted");

  const after = await readTeam(team.id);
  expect(after.version, "the write bumped the team version once").toBe(team.version + 1);
  const created = after.work_types.find((w) => w.slug === "triage");
  expect(created, "work type in the readback").toBeTruthy();
  expect(created?.autonomy_override).toBe(0);
  expect(created?.admission_rule).toBe("Issues in scope");
  expect(created?.triggers.map((t) => [t.trigger_kind, t.enabled])).toEqual([]);

  // Add the legacy label trigger from Work intake, where triggers and rules are edited.
  await page.getByRole("button", { name: "Work intake", exact: true }).click();
  await expect(page.getByTestId("team-work-setup")).toBeVisible({ timeout: 30_000 });
  await page.getByTestId("team-work-edit-triage").click();
  await page.getByTestId("team-work-trigger-label").check();
  await page.getByTestId("team-work-save").click();
  await expect.poll(async () => {
    const current = await readTeam(team.id);
    return current.work_types.find((w) => w.slug === "triage")?.triggers.map((t) => [t.trigger_kind, t.enabled]);
  }).toEqual([["label", true]]);
  const with_trigger = await readTeam(team.id);

  await page.getByTestId("team-work-edit-triage").click();
  await page.getByTestId("team-work-override").selectOption("inherit");
  await page.getByTestId("team-work-save").click();
  await expect(page.getByTestId("team-work-effective-triage")).toContainText("inherited", { timeout: 30_000 });
  const reverted = await readTeam(team.id);
  expect(reverted.version, "reverting bumps the version once").toBe(with_trigger.version + 1);
  expect(reverted.work_types.find((w) => w.slug === "triage")?.autonomy_override).toBe("inherit");
});

test("a stale save from Work setup is refused and the panel shows the current team", async ({ page }) => {
  const team = await createTeam("work-stale");
  await signIn(page);
  await openWorkSetup(page, team, "Policies");
  await expect(page.getByTestId("team-work-version")).toHaveText(`version ${team.version}`);

  // Someone else moves the team while this panel still holds the old version.
  const bump = await api(`/coworker-teams/${team.id}`, {
    method: "PATCH",
    body: JSON.stringify({ expected_version: team.version, description: "changed elsewhere" }),
  });
  expect(bump.status, "out-of-band patch").toBe(200);
  const moved = await readTeam(team.id);
  expect(moved.version).toBe(team.version + 1);

  const target = moved.default_autonomy_level === 4 ? 3 : 4;
  await page.getByTestId("team-work-default-level").selectOption(String(target));
  await page.getByTestId("team-work-defaults-save").click();

  // The Team setup shell owns the banner; the panel then shows what the server holds.
  await expect(page.getByTestId("team-conflict-banner")).toBeVisible({ timeout: 15_000 });
  await expect(page.getByTestId("team-work-version")).toHaveText(`version ${moved.version}`, { timeout: 30_000 });
  await expect(page.getByTestId("team-work-default-level")).toHaveValue(String(moved.default_autonomy_level));
  const unchanged = await readTeam(team.id);
  expect(unchanged.default_autonomy_level, "the stale write was not applied").toBe(moved.default_autonomy_level);
  expect(unchanged.version).toBe(moved.version);
});
