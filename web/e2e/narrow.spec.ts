import AxeBuilder from '@axe-core/playwright';
import { expect, test } from '@playwright/test';
import { CLUSTER } from './env.mjs';
import { signIn } from './util';

test.use({ viewport: { width: 390, height: 844 } });

test('on a phone the navigation is a drawer behind Menu', async ({ page }) => {
  await signIn(page, `/c/${CLUSTER}`);
  const menu = page.getByRole('button', { name: 'Menu', exact: true });
  const drawer = page.getByRole('dialog', { name: 'Navigation' });
  await expect(page.locator('.frame > .sidebar')).toBeHidden();
  await expect(menu).toHaveAttribute('aria-expanded', 'false');

  await menu.click();
  await expect(drawer).toBeVisible();
  await expect(page.locator('.menu-button')).toHaveAttribute('aria-expanded', 'true');
  await expect(drawer.getByRole('button', { name: 'Close menu' })).toBeFocused();
  const { violations } = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa']).analyze();
  expect(violations.map((v) => v.id)).toEqual([]);

  // Following a link closes it; so do Escape and a tap beside it.
  await drawer.getByRole('link', { name: 'Topics' }).click();
  await expect(page).toHaveURL(new RegExp(`/c/${CLUSTER}/topics$`));
  await expect(drawer).toBeHidden();
  await expect(menu).toHaveAttribute('aria-expanded', 'false');
  await menu.click();
  await page.keyboard.press('Escape');
  await expect(drawer).toBeHidden();
  await menu.click();
  await page.mouse.click(380, 400);
  await expect(drawer).toBeHidden();

  // Nothing but tables scrolls sideways.
  const wide = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
  expect(wide).toBeLessThanOrEqual(0);
});

test('on a desktop there is no Menu', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await signIn(page, `/c/${CLUSTER}`);
  await expect(page.getByRole('button', { name: 'Menu', exact: true })).toBeHidden();
  await expect(page.locator('.frame > .sidebar')).toBeVisible();
});
