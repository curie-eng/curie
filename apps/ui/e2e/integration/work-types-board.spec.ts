import { expect, test, type Locator, type Page } from "@playwright/test";
import { seedWorkItems, type SeededWorkItems } from "../support/seedWorkItems";

// Live-backend E2E for work types on the Work view, against the items
// seed_factory.py stamps: one admitted typed item, one derived-backfill item and
// one untyped item, next to the untyped items seeded before work types existed.
// Signs in with a login code minted with the platform key, opens Work, and checks
// the cards, the detail panel and both breakdowns against what GET /work-items
// returns. Needs the API (CURIE_API_TARGET) on a migrated database, the platform
// key (CURIE_API_KEY, default the dev key) and PW_INTEGRATION=1.

const API = process.env.CURIE_API_TARGET ?? "http://localhost:8000";
const API_KEY = process.env.CURIE_API_KEY ?? "curie-dev-key";

const api = (path: string, init?: RequestInit) =>
  fetch(`${API}${path}`, { ...init, headers: { "X-API-Key": API_KEY, ...(init?.headers ?? {}) } });

type Seeded = SeededWorkItems & {
  typed_work_item_id: string;
  derived_work_item_id: string;
  untyped_work_item_id: string;
  work_type_id: string;
  work_type_name: string;
};

type ListedItem = {
  id: string;
  tracker: { issue_id: string; url: string };
  repository: { path: string };
  work_type: { id: string; name: string; source: string } | null;
  autonomy_level_at_intake: number | null;
};

async function signIn(page: Page) {
  const resp = await api("/console/login-codes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ subject: "work-types-board@example.com" }),
  });
  expect(resp.status, "login code mint").toBe(201);
  const { code } = await resp.json();
  await page.goto("/?api=1");
  await expect(page.getByTestId("console-login")).toBeVisible({ timeout: 15_000 });
  await page.getByLabel("login code").fill(code);
  await page.getByTestId("console-login-submit").click();
  await expect(page.getByRole("navigation")).toBeVisible({ timeout: 15_000 });
}

// The rows of a breakdown card as { label: count }, read from the DOM.
async function rows(card: Locator): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const row of await card.locator("> div").all()) {
    const cells = row.locator("> span");
    out[(await cells.first().innerText()).trim()] = Number((await cells.last().innerText()).trim());
  }
  return out;
}

const sum = (counts: Record<string, number>) => Object.values(counts).reduce((a, b) => a + b, 0);

test("Work shows work types on cards and detail, a by-type breakdown, and an untyped-only fallback", async ({ page }) => {
  const seeded = seedWorkItems() as Seeded;
  for (const key of ["typed_work_item_id", "derived_work_item_id", "untyped_work_item_id", "work_type_id", "work_type_name"] as const) {
    expect(seeded[key], `${key} was seeded`).toBeTruthy();
  }

  const listed = (await (await api("/work-items?limit=200")).json()).items as ListedItem[];
  const byId = new Map(listed.map((i) => [i.id, i]));
  const typed = listed.filter((i) => i.work_type !== null);
  const untyped = listed.filter((i) => i.work_type === null);
  expect(typed.map((i) => i.id).sort(), "the API stamps exactly the two typed items").toEqual(
    [seeded.typed_work_item_id, seeded.derived_work_item_id].sort(),
  );
  expect(byId.get(seeded.typed_work_item_id)?.work_type).toMatchObject({ id: seeded.work_type_id, name: seeded.work_type_name, source: "admitted" });
  expect(byId.get(seeded.derived_work_item_id)?.work_type).toMatchObject({ id: seeded.work_type_id, source: "derived_backfill" });
  expect(untyped.map((i) => i.id), "the untyped seeded item reads back untyped").toContain(seeded.untyped_work_item_id);

  await signIn(page);
  await page.getByRole("navigation").getByRole("button", { name: "Work", exact: true }).click();
  await expect(page.getByTestId("work-board")).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("work-card")).toHaveCount(listed.length);

  const card = (id: string) => {
    const item = byId.get(id)!;
    const ref = [item.repository.path, item.tracker.issue_id].join("#");
    return page.getByRole("button", { name: `Open ${ref}` });
  };

  // Cards: the admitted item names its type, the derived item names it and is marked, the untyped item shows neither.
  const typedCard = card(seeded.typed_work_item_id);
  await expect(typedCard.getByTestId("work-type-chip")).toHaveText(seeded.work_type_name);
  await expect(typedCard.getByTestId("work-type-derived")).toHaveCount(0);
  const derivedCard = card(seeded.derived_work_item_id);
  await expect(derivedCard.getByTestId("work-type-chip")).toHaveText(seeded.work_type_name);
  await expect(derivedCard.getByTestId("work-type-derived")).toBeVisible();
  const untypedCard = card(seeded.untyped_work_item_id);
  await expect(untypedCard.getByTestId("work-type-chip")).toHaveCount(0);
  await expect(untypedCard.getByTestId("work-type-derived")).toHaveCount(0);

  // By work type: one row per type, counted over the typed items the API returned.
  const expectedByType: Record<string, number> = {};
  for (const item of typed) expectedByType[item.work_type!.name] = (expectedByType[item.work_type!.name] ?? 0) + 1;
  expect(await rows(page.getByTestId("work-breakdown-type"))).toEqual(expectedByType);

  // The by trigger and by status cards cover only untyped items, and the not-recorded card is gone.
  await expect(page.getByTestId("work-types-card")).toHaveCount(0);
  expect(sum(await rows(page.getByTestId("work-breakdown-status")))).toBe(untyped.length);
  expect(sum(await rows(page.getByTestId("work-breakdown-trigger")))).toBe(untyped.length);

  // Detail: work type, autonomy level at intake and the tracker link.
  await typedCard.click();
  const detail = page.getByTestId("factory-detail");
  await expect(detail).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("work-intake-type")).toHaveText(seeded.work_type_name);
  const level = byId.get(seeded.typed_work_item_id)!.autonomy_level_at_intake;
  expect(level, "the typed item carries its autonomy level at intake").not.toBeNull();
  await expect(page.getByTestId("work-intake-level")).toHaveText(`Level ${level}`);
  await expect(detail.locator(`a[href="${byId.get(seeded.typed_work_item_id)!.tracker.url}"]`)).toBeVisible();

  await derivedCard.click();
  await expect(page.getByTestId("work-intake-type")).toContainText("derived from history");
  await expect(page.getByTestId("work-intake-level")).toHaveText("Not recorded");

  await untypedCard.click();
  await expect(page.getByTestId("work-intake-type")).toHaveText("Not recorded");
});
