import { expect, test } from '@playwright/test';
import { BASE_PATH, BASE_PORT, CLUSTER, PASSWORD, USER } from './env.mjs';

const at = `http://127.0.0.1:${BASE_PORT}`;
const app = at + BASE_PATH;

test('under a base path: sign in, follow links, reload a deep page, tail a topic, sign out', async ({ page }) => {
  const outside: string[] = [];
  page.on('request', (r) => r.url().startsWith(at) && !r.url().startsWith(app) && outside.push(r.url()));

  // The root points at the app; a deep page sends the visitor to sign in and back.
  await page.goto(at + '/');
  await expect(page).toHaveURL(new RegExp(`${BASE_PATH}/login\\?next=%2F$`));
  outside.length = 0;
  await page.goto(`${app}/c/${CLUSTER}/topics`);
  await expect(page).toHaveURL(new RegExp(`${BASE_PATH}/login\\?next=`));
  await page.getByLabel('Username').fill(USER);
  await page.getByLabel('Password').fill(PASSWORD);
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/topics`);
  await expect(page.getByRole('heading', { name: 'Topics' })).toBeVisible();

  // Links carry the prefix, so they also work in a new tab; a click stays in the app.
  const brokers = page.locator('nav.sidebar').getByRole('link', { name: 'Brokers' });
  await expect(brokers).toHaveAttribute('href', `${BASE_PATH}/c/${CLUSTER}/brokers`);
  await brokers.click();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/brokers`);
  await expect(brokers).toHaveClass(/active/);
  await page.getByRole('link', { name: 'Log dirs' }).click();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/brokers/~logdirs`);
  await page.reload();
  await expect(page.getByRole('link', { name: 'Log dirs' })).toHaveClass(/active/);
  await page.goBack();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/brokers`);

  // Keyboard navigation and the search form go through the router too.
  await page.locator('h1').click();
  await page.keyboard.press('g');
  await page.keyboard.press('t');
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/topics`);
  await page.getByLabel('Show internal').check();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/topics?internal=1`);
  const name = `e2e-base-${Date.now()}`;
  const api = `${app}/api/clusters/${CLUSTER}/topics`;
  expect((await page.request.post(api, { data: { name, partitions: 1, replicationFactor: 1 } })).ok()).toBe(true);
  await expect.poll(async () => (await page.request.post(`${api}/${name}/messages`, { data: { key: 'k1', value: 'hello' } })).status(), { timeout: 15_000 }).toBe(200);
  await page.getByLabel('Search name').fill(name);
  await page.getByRole('link', { name }).click();
  await page.getByRole('link', { name: 'Messages' }).click();
  await expect(page).toHaveURL(`${app}/c/${CLUSTER}/topics/${name}/messages`);
  // The message stream is an EventSource of its own.
  await expect(page.getByRole('row', { name: /k1/ })).toContainText('hello');
  await expect(page.getByRole('link', { name: /Export/ }).first()).toHaveAttribute('href', new RegExp(`^${BASE_PATH}/api/`));
  await page.request.delete(`${api}/${name}`);

  await page.getByRole('link', { name: 'ottla' }).click();
  await expect(page).toHaveURL(app + '/');
  await expect(page.locator('.card', { hasText: CLUSTER })).toContainText('Online');
  await page.getByRole('button', { name: 'Sign out' }).click();
  await expect(page).toHaveURL(app + '/login');
  expect(outside).toEqual([]);
});
