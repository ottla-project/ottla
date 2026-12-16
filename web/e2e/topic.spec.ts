import { expect, test } from '@playwright/test';
import { CLUSTER } from './env.mjs';
import { signIn } from './util';

test.describe('in Seoul', () => {
  test.use({ timezoneId: 'Asia/Seoul' });
  test('a time is typed in the chosen zone and kept as the same instant in the link', async ({ page }) => {
    await signIn(page, `/c/${CLUSTER}/topics/__consumer_offsets/messages?ts=2026-01-01T00:00:05Z`);
    const at = page.getByLabel('Time', { exact: true });
    await expect(at).toHaveValue('2026-01-01T00:00:05');
    await page.getByRole('button', { name: 'Time zone: UTC' }).click();
    await expect(at).toHaveValue('2026-01-01T09:00:05');
    await expect(page.getByRole('button', { name: 'Time zone: +09:00' })).toBeVisible();
    await at.fill('2026-01-01T10:00:07');
    await page.getByRole('button', { name: 'Time zone: +09:00' }).click();
    await expect(at).toHaveValue('2026-01-01T01:00:07');
    await page.getByRole('button', { name: 'Run', exact: true }).click();
    await expect(page).toHaveURL(/ts=2026-01-01T01%3A00%3A07\.000Z/);
  });
});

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

  // Times read in UTC until the top bar switches them to the browser's zone.
  await expect(row).toContainText(/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z/);
  await page.getByRole('button', { name: 'Time zone: UTC' }).click();
  await expect(row).toContainText(/\d\d:\d\d:\d\d\.\d{3}[+-]\d\d:\d\d/);
  await page.getByRole('button', { name: /Time zone: [+-]/ }).click();

  // The row opens from the keyboard too, by a button that says whether it is open.
  const details = row.getByRole('button', { name: 'Details' });
  await details.focus();
  await page.keyboard.press('Enter');
  await expect(details).toHaveAttribute('aria-expanded', 'true');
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

test('project a field, repeat a record, copy to another topic, follow a header across topics', async ({ page }) => {
  const name = 'e2e-msg-' + Date.now();
  const api = `/api/clusters/${CLUSTER}`;
  await signIn(page, `/c/${CLUSTER}/topics`);
  for (const t of [name, name + '-copy']) expect((await page.request.post(`${api}/topics`, { data: { name: t, partitions: 1, replicationFactor: 1 } })).ok()).toBe(true);
  const sent = await page.request.post(`${api}/topics/${name}/messages`, { data: { key: 'k1', value: '{"amount": 42, "user": {"id": "u1"}}', headers: [{ key: 'trace', value: 't-1' }] } });
  expect(sent.ok()).toBe(true);

  await page.goto(`/c/${CLUSTER}/topics/${name}/messages`);
  const row = page.getByRole('row', { name: /k1/ });
  await page.getByText('Columns').click();
  await page.getByLabel('Value fields').fill('user.id, amount');
  await page.getByLabel('Value fields').press('Enter');
  await expect(page.getByRole('columnheader', { name: 'user.id' })).toBeVisible();
  await expect(row.getByRole('cell', { name: 'u1', exact: true })).toBeVisible();
  await page.getByText('Columns').click();

  await row.click();
  await page.getByRole('button', { name: 'Produce again…' }).click();
  const produce = page.getByRole('dialog', { name: 'Produce message' });
  await expect(produce.getByLabel('Key', { exact: true })).toContainText('k1');
  await expect(produce.getByLabel('Headers')).toHaveValue('trace: t-1');
  await produce.getByRole('button', { name: 'Produce' }).click();
  await expect(page.getByText('2 messages')).toBeVisible();

  await page.getByRole('button', { name: 'Copy to topic…' }).click();
  const copy = page.getByRole('dialog', { name: 'Copy records to a topic' });
  await copy.getByLabel('Target topic').fill(name + '-copy');
  await copy.getByRole('button', { name: 'Copy' }).click();
  await expect(copy.getByRole('status')).toContainText('Copied 2 of 2');

  await page.goto(`/c/${CLUSTER}/messages`);
  await page.getByLabel('Topics').fill(name + '*');
  await page.getByLabel('Header', { exact: true }).fill('trace');
  await page.getByLabel('Header value').fill('t-1');
  await page.getByRole('button', { name: 'Run' }).click();
  await expect(page.getByText('4 messages')).toBeVisible();
  await expect(page.getByText('2 topics read')).toBeVisible();
  await page.getByLabel('Header value').fill('other');
  await page.getByRole('button', { name: 'Run' }).click();
  await expect(page.getByText('No messages.')).toBeVisible();

  const hex = await page.request.get(`${api}/topics/${name}/messages/0/0?keySerde=hex&hexUpper=true&hexSep=:`);
  expect((await hex.json()).key).toBe('6B:31');
  for (const t of [name, name + '-copy']) await page.request.delete(`${api}/topics/${t}`);
});

test('preview an offset reset without moving anything', async ({ page }) => {
  const name = 'e2e-reset-' + Date.now();
  const api = `/api/clusters/${CLUSTER}`;
  await signIn(page, `/c/${CLUSTER}/topics`);
  expect((await page.request.post(`${api}/topics`, { data: { name, partitions: 1, replicationFactor: 1 } })).ok()).toBe(true);
  for (const value of ['a', 'b']) expect((await page.request.post(`${api}/topics/${name}/messages`, { data: { value } })).ok()).toBe(true);
  // Committing for a group that has no members creates it.
  expect((await page.request.post(`${api}/groups/${name}/offsets`, { data: { topic: name, to: 'latest' } })).ok()).toBe(true);

  await page.goto(`/c/${CLUSTER}/groups/${name}/reset`);
  await page.getByRole('button', { name: 'Preview' }).click();
  const preview = page.getByRole('table', { name: 'Preview' });
  await expect(preview.getByRole('row').nth(1)).toContainText('-2');
  // Nothing moved.
  expect((await (await page.request.get(`${api}/groups/${name}`)).json()).offsets[0].offset).toBe(2);
  await page.request.delete(`${api}/groups/${name}`);
  await page.request.delete(`${api}/topics/${name}`);
});

test('health, alerts and the audit log load; auto refresh is remembered', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}/health`);
  await expect(page.getByText('Topics checked')).toBeVisible();
  await page.goto('/alerts');
  await expect(page.getByText('No alert rules.')).toBeVisible();
  await page.goto('/audit');
  await page.getByLabel('Search').fill('login');
  await expect(page.getByRole('row', { name: /Session login/ }).first()).toContainText('Allowed');
  await page.getByLabel('Auto refresh').selectOption('5000');
  await page.reload();
  await expect(page.getByLabel('Auto refresh')).toHaveValue('5000');
  await page.getByLabel('Auto refresh').selectOption('0');
});

test('query a topic with SQL, read its document, filter by label, move with the keyboard', async ({ page }) => {
  const name = 'e2e-doc-orders';
  const api = `/api/clusters/${CLUSTER}/topics`;
  await signIn(page, `/c/${CLUSTER}/topics`);
  await page.request.delete(`${api}/${name}`);
  await expect.poll(async () => (await page.request.post(api, { data: { name, partitions: 1, replicationFactor: 1 } })).status(), { timeout: 15_000 }).toBe(200);
  for (const amount of [5, 7, 30]) expect((await page.request.post(`${api}/${name}/messages`, { data: { key: 'k', value: JSON.stringify({ amount }) } })).ok()).toBe(true);

  await page.getByLabel('Label').selectOption('pii');
  const row = page.getByRole('row', { name: new RegExp(name) });
  await expect(row).toContainText('payments');
  await expect(page.locator('tbody tr')).toHaveCount(1);
  await row.getByRole('link', { name }).click();
  await expect(page.getByLabel('Catalog')).toContainText('Paid orders');

  await page.getByRole('link', { name: 'SQL' }).click();
  await page.getByLabel('SQL').fill("SELECT count(*) AS n, sum(value ->> '$.amount') AS total FROM messages");
  await page.getByRole('button', { name: 'Run' }).click();
  await expect(page.getByRole('status')).toContainText('1 rows from 3 records');
  await expect(page.getByRole('row', { name: '3 42' })).toBeVisible();
  await page.getByLabel('SQL').fill('DELETE FROM messages');
  await page.getByRole('button', { name: 'Run' }).click();
  await expect(page.getByRole('alert')).toContainText('only a SELECT');

  await page.getByRole('link', { name: 'Docs' }).click();
  await expect(page.getByRole('heading', { name: 'Orders', exact: true })).toBeVisible();
  await expect(page.getByRole('link', { name: 'runbook' })).toHaveAttribute('href', 'https://example.com/runbook');
  await expect(page.locator('.doc')).toContainText('<script>');
  expect(await page.evaluate(() => (window as { pwned?: number }).pwned)).toBeUndefined();

  await page.locator('h1').click();
  await page.keyboard.press('?');
  const help = page.getByRole('dialog', { name: 'Keyboard shortcuts' });
  await expect(help).toContainText('Consumer groups');
  await page.keyboard.press('Escape');
  await expect(help).toHaveCount(0);
  await page.keyboard.press('g');
  await page.keyboard.press('b');
  await expect(page).toHaveURL(new RegExp(`/c/${CLUSTER}/brokers`));
  await page.request.delete(`${api}/${name}`);
});

test('Load older shows the next page when the first one fits the screen', async ({ page }) => {
  const name = `e2e-page-${Date.now()}`;
  const api = `/api/clusters/${CLUSTER}/topics`;
  // Tall enough that nothing scrolls: no scroll event comes to the table's help.
  await page.setViewportSize({ width: 1400, height: 2200 });
  await signIn(page, `/c/${CLUSTER}`);
  expect((await page.request.post(api, { data: { name, partitions: 1, replicationFactor: 1 } })).ok()).toBe(true);
  for (let i = 0; i < 120; i++) expect((await page.request.post(`${api}/${name}/messages`, { data: { value: `v-${i}` } })).ok()).toBe(true);
  await page.goto(`/c/${CLUSTER}/topics/${name}/messages?limit=50`);
  const older = page.getByRole('button', { name: 'Load older' });
  await expect(page.getByRole('cell', { name: 'v-70', exact: true })).toBeVisible();
  await older.click();
  await expect(page.getByText('100 messages')).toBeVisible();
  await expect(page.getByRole('cell', { name: 'v-69', exact: true })).toBeVisible();
  await page.request.delete(`${api}/${name}`);
});

test('the broker tabs load', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}/brokers`);
  await expect(page.getByRole('row', { name: /controller/ })).toContainText('%');
  await page.getByRole('link', { name: 'KRaft quorum' }).click();
  await expect(page.getByRole('heading', { name: 'Voters' })).toBeVisible();
  await page.getByRole('link', { name: 'Features' }).click();
  await expect(page.getByRole('cell', { name: 'metadata.version' })).toBeVisible();
});

test('subscribe clients to metrics, see the subscription, delete it', async ({ page }) => {
  const name = `e2e-sub-${Date.now()}`;
  await signIn(page, `/c/${CLUSTER}/brokers/~client-metrics`);
  await page.getByRole('button', { name: 'New subscription' }).click();
  const form = page.getByRole('dialog', { name: 'New subscription' });
  await form.getByLabel('Name', { exact: true }).fill(name);
  await form.getByLabel('Push interval (ms)').fill('30000');
  await form.getByRole('button', { name: 'Create' }).click();
  await expect(page.getByRole('heading', { name })).toBeVisible();
  await expect(page.getByRole('row', { name: /interval\.ms/ })).toContainText('30000');
  await page.getByRole('row', { name: new RegExp('^' + name) }).getByRole('button', { name: 'Delete' }).click();
  await expect(page.getByRole('button', { name })).toHaveCount(0);
});

test('preview a rebalance with Cruise Control, start it, stop it', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}/brokers`);
  await page.getByRole('link', { name: 'Rebalance' }).click();
  await expect(page.locator('.stat', { hasText: 'Monitored partitions' })).toContainText('40 / 42');
  await page.getByLabel('Goals').fill('RackAwareGoal, DiskUsageDistributionGoal');
  await page.getByRole('button', { name: 'Preview rebalance' }).click();
  await expect(page.locator('.stat', { hasText: 'Replica moves' })).toContainText('12');
  await expect(page.locator('.stat', { hasText: 'Balancedness' })).toContainText('71.2 → 93.5');
  await expect(page.getByRole('row', { name: /DiskUsageDistributionGoal/ })).toContainText('FIXED');
  await page.getByRole('button', { name: 'Rebalance…' }).click();
  await page.getByRole('alertdialog', { name: 'Rebalance cluster' }).getByRole('button', { name: 'Rebalance' }).click();
  await expect(page.locator('.stat', { hasText: 'Executor' })).toContainText('IN_PROGRESS');
  await page.getByRole('button', { name: 'Stop execution' }).click();
  await expect(page.locator('.stat', { hasText: 'Executor' })).toContainText('NO_TASK_IN_PROGRESS');
  await expect(page.getByRole('row', { name: /dryrun=true/ })).toContainText('Completed');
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
  const links = page.locator('.frame > nav.sidebar a');
  await expect(links.first()).toBeVisible();
  // The test broker has no authorizer, so the ACLs page rightly shows the broker's refusal.
  for (const label of (await links.allTextContents()).filter((l) => l !== 'ACLs')) {
    await links.getByText(label, { exact: true }).click();
    await expect(page.locator('main .meta', { hasText: 'Loading…' })).toHaveCount(0);
    await expect(page.locator('main .notice.danger'), label).toHaveCount(0);
  }
});
