import type { Page } from "@playwright/test";

async function selectPage(page: Page, name: string) {
  await page.getByRole("navigation").getByRole("button", { name, exact: true }).click();
}

async function openSavedView(page: Page, nav: "agents" | "versions" | "cost") {
  // The old views remain readable from saved history entries; the current
  // Co-workers page uses its own detail tabs and has no shortcut row.
  await page.evaluate((view) => {
    window.history.pushState({ nav: view }, "", "/");
  }, nav);
  await page.reload();
}

export async function openAgentDirectory(page: Page) {
  await selectPage(page, "Co-workers");
  await openSavedView(page, "agents");
}

export async function openVersionInventory(page: Page) {
  await selectPage(page, "Co-workers");
  await openSavedView(page, "versions");
}

export async function openAllAgentCosts(page: Page) {
  await selectPage(page, "Co-workers");
  await openSavedView(page, "cost");
}

export async function openDetailedWork(page: Page) {
  await selectPage(page, "Work");
  await page.getByRole("button", { name: /Detailed work activity/ }).click();
}

export async function openApprovals(page: Page) {
  await selectPage(page, "Work");
  await page.getByRole("button", { name: /Approvals/ }).click();
}
