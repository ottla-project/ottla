import { expect, request } from '@playwright/test';
import { CLUSTER, PASSWORD, PORT, USER } from './env.mjs';

// A new broker has no __consumer_offsets, which some tests open, until a group commits an offset.
export default async function setup() {
  const api = await request.newContext({ baseURL: `http://127.0.0.1:${PORT}` });
  const name = 'e2e-setup-' + Date.now();
  const at = `/api/clusters/${CLUSTER}`;
  const ok = (send: () => Promise<{ ok(): boolean }>) => expect.poll(async () => (await send()).ok(), { timeout: 60_000 }).toBe(true);
  await ok(() => api.post('/api/auth/login', { data: { username: USER, password: PASSWORD } }));
  await ok(() => api.post(`${at}/topics`, { data: { name, partitions: 1, replicationFactor: 1 } }));
  await ok(() => api.post(`${at}/topics/${name}/messages`, { data: { value: 'a' } }));
  await ok(() => api.post(`${at}/groups/${name}/offsets`, { data: { topic: name, to: 'latest' } }));
  await ok(() => api.get(`${at}/topics/__consumer_offsets`));
  await api.delete(`${at}/groups/${name}`);
  await api.delete(`${at}/topics/${name}`);
  await api.dispose();
}
