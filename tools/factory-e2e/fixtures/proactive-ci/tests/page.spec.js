import { expect, test } from '@playwright/test';

test('the conversion page loads', async ({ page }) => {
  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'Unit converter' })).toBeVisible();
});
