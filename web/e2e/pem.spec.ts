import { existsSync, readFileSync, statSync } from 'node:fs';
import { dirname } from 'node:path';
import { expect, test } from '@playwright/test';
import { CONFIG } from './env.mjs';
import { signIn } from './util';

test('the wizard uploads a certificate and writes its path', async ({ page }) => {
  await signIn(page, '/settings');
  await page.getByRole('button', { name: 'Add cluster' }).click();
  const form = page.getByRole('dialog', { name: 'Add cluster' });
  const pem = '-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n';
  await form.getByLabel('Upload ca certificate').setInputFiles({ name: 'e2e-ca.pem', mimeType: 'application/x-pem-file', buffer: Buffer.from(pem) });
  const stored = dirname(CONFIG) + '/certs/e2e-ca.pem';
  await expect(form.locator('input[name=ca]')).toHaveValue(new RegExp('certs/e2e-ca\\.pem$'));
  expect(existsSync(stored)).toBe(true);
  expect(readFileSync(stored, 'utf8')).toBe(pem);
  expect(statSync(stored).mode & 0o077).toBe(0);

  await form.getByLabel('Upload client key').setInputFiles({ name: 'notes.txt', mimeType: 'text/plain', buffer: Buffer.from(pem) });
  await expect(form.getByRole('alert')).toContainText('must end in');
});
