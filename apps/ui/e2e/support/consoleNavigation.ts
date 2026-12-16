import type { Page } from "@playwright/test";

async function selectPage(page: Page, name: string) {
  await page.getByRole("navigation").getByRole("button", { name, exact: true }).click();
}

export async function openAgentDirectory(page: Page) {
  await selectPage(page, "Co-workers");
  await page.getByRole("button", { name: /Agent directory/ }).click();
}

export async function openVersionInventory(page: Page) {
  await selectPage(page, "Co-workers");
  await page.getByRole("button", { name: /Version inventory/ }).click();
}

export async function openAllAgentCosts(page: Page) {
  await selectPage(page, "Co-workers");
  await page.getByRole("button", { name: /All agent costs/ }).click();
}

export async function openDetailedWork(page: Page) {
  await selectPage(page, "Work");
  await page.getByRole("button", { name: /Detailed work activity/ }).click();
}

export async function openApprovals(page: Page) {
  await selectPage(page, "Work");
  await page.getByRole("button", { name: /Approvals/ }).click();
}
