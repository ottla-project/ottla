import { expect, test } from '@playwright/test';
import { CLUSTER } from './env.mjs';
import { signIn } from './util';

test('create a topic, produce to it, read the message back, delete the topic', async ({ page }) => {
  const name = 'e2e-' + Date.now();
  await signIn(page, `/c/${CLUSTER}/topics`);
  await page.getByRole('button', { name: 'Create topic' }).click();
  const create = page.getByRole('dialog', { name: 'Create topic' });
  await create.getByLabel('Name', { exact: true }).fill(name);
  await create.getByLabel('Partitions').fill('2');
  await create.getByRole('button', { name: 'Create' }).click();
  await expect(page.getByRole('heading', { name })).toBeVisible();

  await page.getByRole('link', { name: 'Messages' }).click();
  await expect(page.getByText('No messages.')).toBeVisible();
  await page.getByRole('button', { name: 'Produce' }).click();
  const produce = page.getByRole('dialog', { name: 'Produce message' });
  // A payload that has to be JSON is held back until it parses.
  await produce.getByLabel('Value serde').selectOption('protobuf-file');
  await produce.getByLabel('Value', { exact: true }).fill('{"amount": }');
  await produce.getByRole('button', { name: 'Produce' }).click();
  await expect(produce.getByRole('alert')).toContainText('JSON');
  expect(await page.evaluate(() => CSS.highlights.get('syn-error')?.size)).toBe(1);
  await produce.getByLabel('Value serde').selectOption('');
  await expect(produce.getByRole('alert')).toHaveCount(0);
  await produce.getByLabel('No key').uncheck();
  await produce.getByLabel('Key', { exact: true }).fill('k1');
  await produce.getByLabel('Value', { exact: true }).fill('{"amount": 42}');
  await produce.getByLabel('Headers').fill('source: e2e');
  await produce.getByRole('button', { name: 'Produce' }).click();
  await expect(produce).toBeHidden();

  const row = page.getByRole('row', { name: /k1/ });
  await expect(row).toContainText('{"amount": 42}');
  await page.getByText('Columns').click();
  await page.getByLabel('Headers').check();
  await expect(row).toContainText('source=e2e');
  await expect(page.getByText('1 messages')).toBeVisible();

  // Times read in UTC.
  await expect(row).toContainText(/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z/);

  // The row opens from the keyboard too.
  await row.focus();
  await page.keyboard.press('Enter');
  await expect(page.locator('tr.detail')).toContainText('source: e2e');
  // The JSON value is colored once the lexers load, and the ranges go away with the row.
  const colored = () => page.evaluate(() => CSS.highlights.get('syn-number')?.size);
  await expect.poll(colored).toBe(1);
  await page.keyboard.press('Enter');
  await expect(page.locator('tr.detail')).toHaveCount(0);
  expect(await colored()).toBe(0);

  // A filter that does not compile holds Run back.
  await page.getByLabel('Filter', { exact: true }).fill('value.amount >');
  await expect.poll(() => page.getByLabel('Filter', { exact: true }).evaluate((e: HTMLInputElement) => e.validationMessage)).toContain('filter');

  // A filter that sees the parsed value.
  await page.getByLabel('Filter', { exact: true }).fill('value.amount > 100');
  await page.getByRole('button', { name: 'Run' }).click();
  await expect(page.getByText('No messages.')).toBeVisible();
  await expect(page.getByText('1 scanned')).toBeVisible();

  // The stats scheduler samples every second here; the page reads the history once, on load.
  await page.getByRole('main').getByRole('link', { name: 'Overview' }).click();
  await expect(async () => {
    await page.reload();
    await expect(page.getByRole('img', { name: 'Messages in per second' })).toBeVisible({ timeout: 1000 });
  }).toPass({ timeout: 15_000 });

  await page.getByRole('button', { name: 'Delete' }).click();
  const confirm = page.getByRole('alertdialog', { name: 'Delete topic' });
  const del = confirm.getByRole('button', { name: 'Delete' });
  await expect(del).toBeDisabled();
  await confirm.getByRole('textbox').fill(name);
  await del.click();
  await expect(page).toHaveURL(new RegExp(`/c/${CLUSTER}/topics$`));
  await page.getByLabel('Search name').fill(name);
  await expect(page.getByText('No topics match.')).toBeVisible();
});

test('clone a topic, open its tabs, preview a replication change, delete in bulk', async ({ page }) => {
  const name = 'e2e-src-' + Date.now();
  await signIn(page, `/c/${CLUSTER}/topics`);
  await page.getByRole('button', { name: 'Create topic' }).click();
  const create = page.getByRole('dialog', { name: 'Create topic' });
  await create.getByLabel('Name', { exact: true }).fill(name);
  await create.getByLabel('Partitions').fill('2');
  await create.getByLabel('Retention (ms)').fill('3600000');
  await create.getByRole('button', { name: 'Create' }).click();
  await expect(page.getByRole('heading', { name })).toBeVisible();

  await page.getByText('More').click();
  await page.getByRole('button', { name: 'Clone…' }).click();
  await expect(create.getByLabel('Partitions')).toHaveValue('2');
  await expect(create.getByLabel('Retention (ms)')).toHaveValue('3600000');
  await create.getByLabel('Name', { exact: true }).fill(name + '-copy');
  await create.getByRole('button', { name: 'Create' }).click();
  await expect(page.getByRole('heading', { name: name + '-copy' })).toBeVisible();

  await page.getByRole('link', { name: 'Producers' }).click();
  await expect(page.getByText('No active producers.')).toBeVisible();
  await page.getByRole('link', { name: 'ACLs' }).last().click();
  await expect(page.getByText('no authorizer')).toBeVisible();

  await page.getByText('More').click();
  await page.getByRole('button', { name: 'Replication factor…' }).click();
  const plan = page.getByRole('dialog', { name: 'Change replication factor' });
  await plan.getByLabel('Replication factor').fill('1');
  await plan.getByRole('button', { name: 'Preview' }).click();
  await expect(plan.getByText('Nothing would move.')).toBeVisible();
  await plan.getByRole('button', { name: 'Close' }).click();

  await page.getByRole('link', { name: 'Topics' }).first().click();
  await page.getByLabel('Search name').fill(name);
  await expect(page.getByRole('row', { name: new RegExp(name + '-copy') })).toContainText(/\d+ B/);
  await expect(page.getByRole('row')).toHaveCount(3);
  await page.getByLabel('Select all on this page').check();
  await expect(page.getByText('2 selected')).toBeVisible();
  await page.getByRole('button', { name: 'Delete' }).click();
  const confirm = page.getByRole('alertdialog', { name: 'Delete 2 topics' });
  await confirm.getByRole('textbox').fill('2 topics');
  await confirm.getByRole('button', { name: 'Delete' }).click();
  await expect(page.getByText('No topics match.')).toBeVisible();
});

test('the broker tabs load', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}/brokers`);
  await expect(page.getByRole('row', { name: /controller/ })).toContainText('%');
  await page.getByRole('link', { name: 'KRaft quorum' }).click();
  await expect(page.getByRole('heading', { name: 'Voters' })).toBeVisible();
  await page.getByRole('link', { name: 'Features' }).click();
  await expect(page.getByRole('cell', { name: 'metadata.version' })).toBeVisible();
});

test('a topic that does not exist shows the error without its tabs or actions', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}/topics/no-such-topic`);
  await expect(page.getByRole('alert')).toContainText('not found');
  await expect(page.getByRole('button', { name: 'Delete' })).toHaveCount(0);
  await expect(page.getByRole('link', { name: 'Messages' })).toHaveCount(0);
  await expect(page).toHaveTitle(`no-such-topic · ${CLUSTER} | ottla`);
  await page.getByRole('link', { name: 'Topics' }).first().click();
  await expect(page).toHaveTitle(`Topics · ${CLUSTER} | ottla`);
});

test('every sidebar page of a cluster loads without an error', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}`);
  const links = page.locator('nav.sidebar a');
  await expect(links.first()).toBeVisible();
  // The test broker has no authorizer, so the ACLs page rightly shows the broker's refusal.
  for (const label of (await links.allTextContents()).filter((l) => l !== 'ACLs')) {
    await links.getByText(label, { exact: true }).click();
    await expect(page.locator('main .meta', { hasText: 'Loading…' })).toHaveCount(0);
    await expect(page.locator('main .notice.danger'), label).toHaveCount(0);
  }
});
