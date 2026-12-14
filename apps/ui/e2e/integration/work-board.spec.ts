import { expect, test, type Page } from "@playwright/test";
import { seedWorkItems, SEEDED_STATE_BY_KEY } from "../support/seedWorkItems";

// Live-backend E2E for the Work and Team setup sidebar slots, against work items
// seeded by seed_factory.py: sign in with a login code minted with the platform
// key, open Work from the sidebar, check every lane holds the cards the API
// reports, reload and check Work is still the active view, then check Back. Needs
// the API (CURIE_API_TARGET) on a migrated database, the platform key
// (CURIE_API_KEY, default the dev key) and PW_INTEGRATION=1.

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, { ...init, headers: { "X-API-Key": API_KEY, ...(init?.headers ?? {}) } });

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ subject: "work-board@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

const sidebar = (page: Page) => page.getByRole("navigation");
const current = (page: Page, label: string) => sidebar(page).getByRole("button", { name: label, exact: true });

// Where each seeded state lands, written out here so a wrong placement in the view
// fails this spec. `questions` is a finished item a person still has to answer.
const LANE_BY_KEY = {
  scheduled: "queued",
  waiting: "queued",
  running: "working",
  selected: "waiting-on-people",
  questions: "waiting-on-people",
  published: "completed",
  failed: "completed",
  cancelled: "completed",
  expired: "completed",
} as const;

test("Work opens from the sidebar with every lane filled, survives a reload and Back", async ({ page }) => {
  const seeded = seedWorkItems();
  await signIn(page);

  await current(page, "Work").click();
  await expect(current(page, "Work")).toHaveAttribute("aria-current", "page");
  const board = page.getByTestId("work-board");
  await expect(board).toBeVisible({ timeout: 30_000 });

  const lanes = page.getByTestId(/^work-lane-/);
  await expect(lanes).toHaveCount(4);
  for (const lane of ["queued", "working", "waiting-on-people", "completed"]) {
    await expect(page.getByTestId(`work-lane-${lane}`).getByTestId("work-card").first(), `${lane} lane has a card`).toBeVisible();
  }

  // Each seeded item sits in the lane for its state, and the card count matches what the API returns.
  for (const [key, lane] of Object.entries(LANE_BY_KEY)) {
    // The API's background pass moves a freshly seeded queued request to waiting within seconds; both belong to Queued.
    const state = SEEDED_STATE_BY_KEY[key as keyof typeof SEEDED_STATE_BY_KEY];
    const states = lane === "queued" ? ["queued", "waiting"] : [state];
    const match = states.map((st) => `[data-testid="work-card"][data-state="${st}"]`).join(", ");
    const card = page.getByTestId(`work-lane-${lane}`).locator(match);
    await expect(card.first(), `${key} card in ${lane}`).toBeVisible();
    expect(seeded[`${key}_work_item_id` as keyof typeof seeded], `${key} was seeded`).toBeTruthy();
  }
  const listed = await (await api("/work-items?limit=200")).json();
  await expect(page.getByTestId("work-card")).toHaveCount(listed.items.length);

  // A reload keeps Work as the active view.
  await page.reload();
  await expect(current(page, "Work")).toHaveAttribute("aria-current", "page", { timeout: 30_000 });
  await expect(page.getByTestId("work-board")).toBeVisible({ timeout: 30_000 });

  // Leave for Team setup, then Back returns to Work; Back again returns to the page before it.
  await current(page, "Team setup").click();
  await expect(current(page, "Team setup")).toHaveAttribute("aria-current", "page");
  await expect(page.getByTestId("team-select")).toBeVisible({ timeout: 30_000 });
  await page.goBack();
  await expect(current(page, "Work")).toHaveAttribute("aria-current", "page");
  await expect(page.getByTestId("work-board")).toBeVisible();
  await page.goBack();
  await expect(current(page, "Overview")).toHaveAttribute("aria-current", "page");
});

test("Team setup survives a reload", async ({ page }) => {
  await signIn(page);
  await current(page, "Team setup").click();
  await expect(page.getByTestId("team-select")).toBeVisible({ timeout: 30_000 });
  await page.reload();
  await expect(current(page, "Team setup")).toHaveAttribute("aria-current", "page", { timeout: 30_000 });
  await expect(page.getByTestId("team-select")).toBeVisible({ timeout: 30_000 });
});
