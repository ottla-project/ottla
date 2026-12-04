import { expect, test } from '@playwright/test';
import { CLUSTER, USER } from './env.mjs';
import { signIn } from './util';

test('a visitor is sent to sign in, and back to where they were going', async ({ page }) => {
  await page.goto(`/c/${CLUSTER}/topics`);
  await expect(page).toHaveURL(/\/login\?next=/);
  await page.getByLabel('Username').fill(USER);
  await page.getByLabel('Password').fill('wrong');
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page.getByRole('alert')).toHaveText('Wrong username or password.');
  await signIn(page, `/c/${CLUSTER}/topics`);
  await expect(page).toHaveURL(new RegExp(`/c/${CLUSTER}/topics$`));
  await expect(page.getByRole('heading', { name: 'Topics' })).toBeVisible();
});

test('the cluster card shows the broker online; signing out ends the session', async ({ page }) => {
  await signIn(page);
  await expect(page.locator('.card', { hasText: CLUSTER })).toContainText('Online');
  await page.getByRole('button', { name: 'Sign out' }).click();
  await expect(page).toHaveURL(/\/login/);
  await page.goto('/settings');
  await expect(page).toHaveURL(/\/login\?next=/);
});

test('the theme switch cycles and survives a reload', async ({ page }) => {
  await signIn(page);
  const html = page.locator('html');
  await page.getByRole('button', { name: 'Theme: auto' }).click();
  await expect(html).toHaveAttribute('data-theme', 'light');
  await page.getByRole('button', { name: 'Theme: light' }).click();
  await expect(html).toHaveAttribute('data-theme', 'dark');
  await page.reload();
  await expect(html).toHaveAttribute('data-theme', 'dark');
  await expect(page.getByRole('button', { name: 'Theme: dark' })).toBeVisible();
});
