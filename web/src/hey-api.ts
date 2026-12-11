import { BASE } from './base';
import type { CreateClientConfig } from './client/client.gen';

/** Leaves out what the server reads as absent: undefined, null, '' and false. */
function query(q: Record<string, unknown>): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(q)) if (v !== undefined && v !== null && v !== '' && v !== false) qs.set(k, String(v));
  return qs.toString();
}

export const createClientConfig: CreateClientConfig = (config) => ({ ...config, baseUrl: BASE + '/api', querySerializer: query });
