import { test, expect, type Locator, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// The Autonomy panel's work type rows in the stackless suite: the co-worker
// team readback is stubbed with the same two work types the unit tests use, and
// every API request is intercepted here. Any non-GET request is recorded and
// refused so an accidental write cannot reach the preview proxy.

const TEAM_ID = "11111111-1111-1111-1111-111111111111";
const WT_SELECTED = "33333333-3333-3333-3333-333333333331";
const WT_CI = "33333333-3333-3333-3333-333333333332";

const LEVELS = [
  { level: 0, name: "Off", description: "served-off: leave matching signals alone" },
  { level: 1, name: "Supervised", description: "served-1: plan only; ask about everything" },
  { level: 2, name: "Guided", description: "served-2: decide details; ask about structure" },
  { level: 3, name: "Trusted", description: "served-3: decide structure in one service" },
  { level: 4, name: "Autonomous", description: "served-4: decide shared contracts" },
];

const TEAM = {
  id: TEAM_ID,
  tenant_id: "44444444-4444-4444-4444-444444444444",
  slug: "release",
  name: "Release",
  description: "",
  owners: [],
  scopes: [],
  members: [],
  memory_scope_key: `team:${TEAM_ID}`,
  default_autonomy_level: 2,
  default_question_policy: "Ask in the thread",
  work_types: [
    {
      id: WT_SELECTED,
      slug: "selected-issue",
      name: "Selected issue",
      objective: "Resolve an issue a person selected",
      acceptable_result: "A reviewed pull request",
      triggers: [
        { id: "t1", trigger_kind: "label", repository: null, workflow_id: null, enabled: true },
        { id: "t2", trigger_kind: "manual_api", repository: null, workflow_id: null, enabled: true },
      ],
      admission_mode: "allow",
      admission_rule: "Any labelled issue in scope",
      autonomy_override: "inherit",
      effective_autonomy: { level: 2, source: "default" },
      question_policy: null,
      effective_question_policy: "Ask the requester",
      updated_by: { id: "principal:p1", login: "alice" },
      updated_at: "2026-12-01T09:30:00Z",
    },
    {
      id: WT_CI,
      slug: "scheduled-ci-repair",
      name: "CI repair",
      objective: "Repair a failing CI workflow",
      acceptable_result: "A reviewed pull request",
      triggers: [
        {
          id: "t3",
          trigger_kind: "ci_workflow",
          repository: { kind: "github", host: "github.com", project_id: "R_kgDOexample", path: "acme/widgets" },
          workflow_id: 4242,
          enabled: true,
        },
      ],
      admission_mode: "allow",
      admission_rule: "A failing workflow in scope",
      autonomy_override: 3,
      effective_autonomy: { level: 3, source: "override" },
      question_policy: null,
      effective_question_policy: "Ask the requester",
      updated_by: { id: "principal:p1", login: "alice" },
      updated_at: "2026-12-01T09:30:00Z",
    },
  ],
  levels: LEVELS,
  always_ask: "served-always-ask: architecture and unknown scope",
  answer_surfaces: ["github", "console"],
  version: 5,
  policy_version: 2,
  created_at: "2026-11-01T00:00:00Z",
  updated_by: { id: "principal:p1", login: "alice" },
  updated_at: "2026-12-01T09:00:00Z",
};

const json = (status: number, body: unknown) => ({
  status,
  contentType: "application/json",
  body: JSON.stringify(body),
});

async function stubAutonomyApi(page: Page) {
  const writes: Array<{ method: string; url: string }> = [];
  page.on("request", (request) => {
    const { pathname } = new URL(request.url());
    if (pathname.startsWith("/api/") && request.method() !== "GET") {
      writes.push({ method: request.method(), url: request.url() });
    }
  });
  await page.route((url) => url.pathname.startsWith("/api/"), (route) => {
    const request = route.request();
    const { pathname } = new URL(request.url());
    if (request.method() !== "GET") {
      writes.push({ method: request.method(), url: request.url() });
      return route.fulfill(json(405, { detail: "Writes are blocked in the autonomy row spec" }));
    }
    if (pathname === "/api/coworker-teams") return route.fulfill(json(200, { items: [TEAM] }));
    if (pathname === "/api/agents") return route.fulfill(json(200, []));
    if (pathname === "/api/config") return route.fulfill(json(200, {}));
    if (pathname === "/api/deployments") return route.fulfill(json(200, []));
    return route.fulfill(json(200, {}));
  });
  await stubConsoleSession(page);
  return writes;
}

async function openAutonomy(page: Page) {
  await page.goto("/?api=1");
  await page.evaluate(() => window.history.replaceState({ nav: "autonomy" }, ""));
  await page.reload();
  await expect(page.getByTestId("team-autonomy")).toBeVisible();
}

function row(page: Page, slug: string): Locator {
  return page.getByTestId(`team-autonomy-row-${slug}`);
}

async function expectSelected(page: Page, name: "Selected issue" | "CI repair", slug: "selected-issue" | "scheduled-ci-repair", heading: string) {
  await expect(page.getByRole("heading", { name: heading })).toBeVisible();
  await expect(row(page, slug)).toHaveAttribute("data-selected", "true");
  await expect(page.getByRole("button", { name: `${name} →` })).toHaveAttribute("aria-pressed", "true");
}

async function expectDialUnchanged(page: Page) {
  await expect(page.getByRole("button", { name: "Selected issue autonomy: Default" })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("button", { name: "Selected issue autonomy: Guided" })).toHaveAttribute("aria-pressed", "false");
  await expect(page.getByRole("button", { name: "CI repair autonomy: Default" })).toHaveAttribute("aria-pressed", "false");
  await expect(page.getByRole("button", { name: "CI repair autonomy: Trusted" })).toHaveAttribute("aria-pressed", "true");
}

async function clickRowPoint(page: Page, target: Locator, slug: string, point: "padding" | "right-edge") {
  await target.scrollIntoViewIfNeeded();
  if (point === "right-edge") {
    // A narrow row scrolls horizontally; reveal the rightmost populated area.
    await target.evaluate((element) => {
      element.scrollLeft = element.scrollWidth;
    });
  }
  const box = await target.boundingBox();
  expect(box, "the row has a layout box").not.toBeNull();
  const x = point === "padding" ? box.x + box.width / 2 : box.x + box.width - 15;
  const y = point === "padding" ? box.y + 5 : box.y + box.height / 2;
  const hit = await page.evaluate(([px, py]) => {
    const element = document.elementFromPoint(px, py);
    return {
      button: element?.closest("button") !== null,
      row: element?.closest("[data-testid^='team-autonomy-row-']")?.getAttribute("data-testid") ?? null,
    };
  }, [x, y]);
  expect(hit.button, `the ${point} point must not land on a dial control`).toBe(false);
  expect(hit.row, `the ${point} point must land inside the row`).toBe(`team-autonomy-row-${slug}`);
  await page.mouse.click(x, y);
}

async function exercisePointerRow(page: Page) {
  const writes = await stubAutonomyApi(page);
  await openAutonomy(page);

  await expectSelected(page, "Selected issue", "selected-issue", "Selected issue · Level 2 · Guided");
  await expectDialUnchanged(page);

  // Start on CI repair, then use the other row's rightmost summary to select it.
  await row(page, "scheduled-ci-repair").getByText("Override · Trusted").click();
  await expectSelected(page, "CI repair", "scheduled-ci-repair", "CI repair · Level 3 · Trusted");
  await expectDialUnchanged(page);

  // Blank row padding on the unselected row selects it without touching a dial.
  await clickRowPoint(page, row(page, "selected-issue"), "selected-issue", "padding");
  await expectSelected(page, "Selected issue", "selected-issue", "Selected issue · Level 2 · Guided");
  await expectDialUnchanged(page);

  // The right edge of the populated, unselected row selects it too.
  await clickRowPoint(page, row(page, "scheduled-ci-repair"), "scheduled-ci-repair", "right-edge");
  await expectSelected(page, "CI repair", "scheduled-ci-repair", "CI repair · Level 3 · Trusted");
  await expectDialUnchanged(page);

  await expect(page.getByText(/Unsaved preview/)).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Save policy" })).toHaveCount(0);
  expect(writes).toEqual([]);
}

test("clicking blank padding and the populated row's right edge selects the row without a write", async ({ page }) => {
  await exercisePointerRow(page);
});

test("narrow viewport keeps row padding and right-edge selection working without a write", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await exercisePointerRow(page);
  expect(await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)).toBeLessThanOrEqual(0);
});
