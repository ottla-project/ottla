import { expect, type Page } from '@playwright/test';
import { PASSWORD, USER } from './env.mjs';

export async function signIn(page: Page, next = '/') {
  await page.goto('/login?next=' + encodeURIComponent(next));
  await page.getByLabel('Username').fill(USER);
  await page.getByLabel('Password').fill(PASSWORD);
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page.getByRole('button', { name: 'Sign out' })).toBeVisible();
}
