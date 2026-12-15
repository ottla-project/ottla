import { defineConfig } from '@playwright/test';
import { BASE_PATH, BASE_PORT, PORT } from './e2e/env.mjs';

const url = `http://127.0.0.1:${PORT}`;

export default defineConfig({
  testDir: 'e2e',
  globalSetup: './e2e/setup.ts',
  // One server, and the Settings test replaces its state: no parallel runs.
  workers: 1,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  reporter: process.env.CI ? 'github' : 'list',
  use: { baseURL: url, trace: 'retain-on-failure' },
  webServer: [
    { command: 'node e2e/serve.mjs', url: url + '/login', reuseExistingServer: false },
    { command: 'node e2e/serve-base.mjs', url: `http://127.0.0.1:${BASE_PORT}${BASE_PATH}/login`, reuseExistingServer: false },
  ],
});
