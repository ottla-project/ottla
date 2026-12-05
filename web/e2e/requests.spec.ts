import { expect, type Page, test } from '@playwright/test';
import { CLUSTER, PASSWORD } from './env.mjs';
import { signIn } from './util';

async function signInAs(page: Page, user: string, next: string) {
  await page.goto('/login?next=' + encodeURIComponent(next));
  await page.getByLabel('Username').fill(user);
  await page.getByLabel('Password').fill(PASSWORD);
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page.getByRole('button', { name: 'Sign out' })).toBeVisible();
}

test('a refused change is asked for, approved by someone who may make it, and made', async ({ page }) => {
  const name = `e2e-req-${Date.now()}`;
  const api = `/api/clusters/${CLUSTER}/topics`;
  await signIn(page);
  expect((await page.request.post(api, { data: { name, partitions: 1, replicationFactor: 1 } })).ok()).toBe(true);
  await page.getByRole('button', { name: 'Sign out' }).click();

  await signInAs(page, 'viewer', `/c/${CLUSTER}/topics/${name}`);
  await page.getByRole('button', { name: 'Delete' }).click();
  const confirm = page.getByRole('alertdialog', { name: 'Delete topic' });
  await confirm.getByRole('textbox').fill(name);
  await confirm.getByRole('button', { name: 'Delete' }).click();
  await expect(page.getByRole('status').filter({ hasText: 'You may not make this change yourself' })).toContainText(`DELETE /clusters/${CLUSTER}/topics/${name}`);
  await confirm.getByRole('button', { name: 'Cancel' }).click();
  await page.getByRole('button', { name: 'Ask for approval' }).click();
  const ask = page.getByRole('dialog', { name: 'Ask for approval' });
  await ask.getByLabel('Reason').fill('no longer used');
  await ask.getByRole('button', { name: 'Send request' }).click();
  await page.getByRole('link', { name: 'Change requests' }).click();
  const row = page.getByRole('row', { name: new RegExp(name) });
  await expect(row).toContainText('pending');
  // Nobody approves their own request.
  await expect(row.getByRole('button', { name: /Approve/ })).toHaveCount(0);
  const id = (await (await page.request.get('/api/requests')).json())[0].id;
  expect((await page.request.post(`/api/requests/${id}/approve`)).status()).toBe(400);
  await page.getByRole('button', { name: 'Sign out' }).click();

  await signIn(page, '/requests');
  await page.getByRole('row', { name: new RegExp(name) }).getByRole('button', { name: /Approve/ }).click();
  await page.getByLabel('Show decided').check();
  await expect(page.getByRole('row', { name: new RegExp(name) })).toContainText('applied');
  await expect.poll(async () => (await page.request.get(`${api}/${name}`)).status()).toBe(404);
});
