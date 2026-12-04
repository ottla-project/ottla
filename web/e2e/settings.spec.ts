import { existsSync, readFileSync } from 'node:fs';
import { expect, test } from '@playwright/test';
import { CLUSTER, CONFIG } from './env.mjs';
import { signIn } from './util';

test('check, add a cluster with the wizard, apply, and put the file back', async ({ page }) => {
  const original = readFileSync(CONFIG, 'utf8');
  await signIn(page, '/settings');
  const editor = page.getByRole('textbox', { name: 'Configuration' });
  const text = () => editor.evaluate((e) => e.textContent);
  await expect.poll(text).toBe(original);
  const save = page.getByRole('button', { name: 'Save and apply…' });
  await expect(save).toBeDisabled();

  await page.getByRole('button', { name: 'Check' }).click();
  await expect(page.getByText('The configuration parses.')).toContainText(CLUSTER + ' reachable');

  await editor.fill('listen = ');
  await page.getByRole('button', { name: 'Check' }).click();
  await expect(page.getByRole('alert')).toBeVisible();

  // Typed line breaks and Tab end up in the text, and the text is colored.
  await editor.fill('');
  await editor.pressSequentially('a = 1');
  await editor.press('Enter');
  await editor.press('Tab');
  await editor.pressSequentially('b = "x"');
  await expect.poll(text).toBe('a = 1\n  b = "x"');
  await expect.poll(() => page.evaluate(() => ['number', 'string'].map((k) => CSS.highlights.get('syn-' + k)?.size))).toEqual([1, 1]);
  await editor.fill(original);

  await page.getByRole('button', { name: 'Add cluster…' }).click();
  const wizard = page.getByRole('dialog', { name: 'Add cluster' });
  await wizard.getByLabel('Name', { exact: true }).fill('spare');
  await wizard.getByLabel('Bootstrap servers').fill('127.0.0.1:1');
  await wizard.getByLabel('Authentication').selectOption('scram-sha-512');
  await wizard.getByLabel('Username').fill('ottla');
  await wizard.getByLabel('Password').fill('${KAFKA_PASSWORD}');
  await wizard.getByRole('button', { name: 'Add to configuration' }).click();
  await expect(wizard).toBeHidden();
  const block = '[[clusters]]\nname = "spare"\nbootstrap = "127.0.0.1:1"\n[clusters.sasl]\nmechanism = "scram-sha-512"\nusername = "ottla"\npassword = "${KAFKA_PASSWORD}"\n';
  await expect.poll(text).toBe(original.replace(/\n*$/, '\n\n') + block);

  // The environment variable is not set, so the server refuses the file and leaves it alone.
  await save.click();
  const confirm = page.getByRole('alertdialog', { name: 'Save and apply' });
  await confirm.getByRole('button', { name: 'Apply' }).click();
  await expect(confirm.getByRole('alert')).toContainText('KAFKA_PASSWORD');
  expect(readFileSync(CONFIG, 'utf8')).toBe(original);
  await confirm.getByRole('button', { name: 'Cancel' }).click();

  const next = (await text())!.replace('${KAFKA_PASSWORD}', 'pw');
  await editor.fill(next);
  await save.click();
  await confirm.getByRole('button', { name: 'Apply' }).click();
  await expect(page.getByText('Applied.')).toBeVisible();
  const row = page.getByRole('row', { name: /spare/ });
  await expect(row).toContainText('scram-sha-512 as ottla');
  expect(readFileSync(CONFIG, 'utf8')).toBe(next);
  expect(readFileSync(CONFIG.replace(/toml$/, 'toml.bak'), 'utf8')).toBe(original);
  expect(existsSync(CONFIG + '.tmp')).toBe(false);

  // The session outlives the swap, and the new cluster is in the list.
  await page.goto('/');
  await expect(page.locator('.card', { hasText: 'spare' })).toBeVisible();

  await page.goto('/settings');
  await expect.poll(text).toBe(next);
  await editor.fill(original);
  await save.click();
  await confirm.getByRole('button', { name: 'Apply' }).click();
  await expect(page.getByText('Applied.')).toBeVisible();
  await expect(row).toHaveCount(0);
  expect(readFileSync(CONFIG, 'utf8')).toBe(original);
});
