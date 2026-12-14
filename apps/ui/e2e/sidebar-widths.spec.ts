import { test, expect } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// The console sidebar after the Traces, Logs, Metrics and Usage views were removed: render it at a
// phone width and a desktop width and check what a person sees. Items must be
// exactly the kept pages, in order, each inside the viewport, with no sideways
// scroll. At 1280px the sidebar is a column beside the page; at 390px it stacks
// above the page with its items in a wrapping row.

test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
  await page.route(/\/api\/agents(\?.*)?$/, (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: "[]" }),
  );
});

const ITEMS = ["Overview", "Agents", "Coworker", "Work", "Team setup", "Memory", "Evals", "Approvals", "Versions", "Connections", "Settings"];

for (const [width, height] of [
  [1280, 900],
  [390, 844],
] as const) {
  test(`sidebar at ${width}px lists the kept pages inside the viewport`, async ({ page }, testInfo) => {
    await page.setViewportSize({ width, height });
    await page.goto("/?api=1");

    const nav = page.getByRole("navigation");
    await expect(nav).toBeVisible();
    const buttons = nav.getByRole("button");
    await expect(buttons).toHaveCount(ITEMS.length);
    expect((await buttons.allTextContents()).map((t) => t.replace(/\d+$/, "").trim())).toEqual(ITEMS);
    await expect(nav.getByText("Observability")).toHaveCount(0);

    const boxes = [];
    for (let i = 0; i < ITEMS.length; i++) {
      const box = await buttons.nth(i).boundingBox();
      expect(box, ITEMS[i]).not.toBeNull();
      expect(box!.x, ITEMS[i]).toBeGreaterThanOrEqual(0);
      expect(box!.x + box!.width, ITEMS[i]).toBeLessThanOrEqual(width);
      boxes.push(box!);
    }

    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    expect(overflow, "no horizontal scroll").toBeLessThanOrEqual(0);

    if (width >= 1280) {
      // A column: every item sits below the one before it, in one x position.
      for (let i = 1; i < boxes.length; i++) expect(boxes[i].y).toBeGreaterThan(boxes[i - 1].y);
      expect(new Set(boxes.map((b) => Math.round(b.x))).size).toBe(1);
    } else {
      // Stacked above the page: the page content starts below the last item row.
      const main = await page.locator(".app-main").boundingBox();
      const lowest = Math.max(...boxes.map((b) => b.y + b.height));
      expect(main!.y).toBeGreaterThanOrEqual(lowest);
    }

    const path = testInfo.outputPath(`sidebar-${width}x${height}.png`);
    await page.screenshot({ path });
    await testInfo.attach(`sidebar-${width}x${height}`, { path, contentType: "image/png" });
  });
}
