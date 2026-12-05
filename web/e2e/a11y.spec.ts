import AxeBuilder from '@axe-core/playwright';
import { expect, test } from '@playwright/test';
import { CLUSTER } from './env.mjs';
import { signIn } from './util';

// What a screen reader depends on: names, roles, labels, landmarks, contrast.
const pages = ['/', `/c/${CLUSTER}`, `/c/${CLUSTER}/topics`, `/c/${CLUSTER}/topics/__consumer_offsets`, `/c/${CLUSTER}/topics/__consumer_offsets/messages`, `/c/${CLUSTER}/groups`, `/c/${CLUSTER}/brokers`, `/c/${CLUSTER}/health`, `/c/${CLUSTER}/messages`, '/audit', '/alerts', '/settings'];

test('no page has an accessibility violation axe can find', async ({ page }) => {
  await signIn(page);
  const found: string[] = [];
  for (const path of pages) {
    await page.goto(path);
    await expect(page.locator('main .meta', { hasText: 'Loading…' })).toHaveCount(0);
    const { violations } = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa']).analyze();
    for (const v of violations) found.push(`${path}: ${v.id} (${v.impact}) ${v.nodes.slice(0, 3).map((n) => n.target.join(' ')).join(' | ')}`);
  }
  expect(found).toEqual([]);
});

test('the login page has no accessibility violation axe can find', async ({ page }) => {
  await page.goto('/login');
  const { violations } = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa']).analyze();
  expect(violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(' ')).join(' | ')}`)).toEqual([]);
});
