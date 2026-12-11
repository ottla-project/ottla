import { BASE, strip } from './base';
import { client } from './client/client.gen';
// The client and wire types come from the server's OpenAPI document; regenerate with `pnpm gen:api`.
export * from './client';

/** The `done` event of a message stream. */
export type MessagesDone = { cursor: Record<string, number>; more: boolean; partial: boolean; scanned: number };

client.interceptors.response.use((res) => {
  if (res.status !== 401 || strip(location.pathname) === '/login') return res;
  // Session missing or expired: sign in, then come back here.
  location.assign(BASE + '/login?next=' + enc(strip(location.pathname) + location.search));
  return new Promise<Response>(() => {});
});
// What the server answers on failure is `{ error }`.
client.interceptors.error.use((e, res) => (e instanceof Error ? e : new Error((e as { error?: string } | undefined)?.error || res?.statusText || String(e))));

export const enc = encodeURIComponent;
