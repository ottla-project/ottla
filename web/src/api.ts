// Wire types come from the server's OpenAPI document; regenerate with `pnpm gen:api`.
export type {
  Acl, Broker, ClusterRef, ConfigEntry, ConnectorRow, Group, GroupDetail, GroupLag, GroupMember, GroupOffset, LogDir, Me, MemberTasks, Message,
  Overview, Partition, Quota, Reassignment, SchemaDetail, SchemaVersion, ScramUser, Subtopology, Topic, TopicGroup, TopicSummary, Topology,
} from './api.gen';
export type { BrokerSummary as BrokerMetrics } from './api.gen';

// Passed through from Kafka Connect, so the server has no schema for them.
export type ConnectorTask = { id: number; state: string; worker_id: string; trace?: string };
export type ConnectorDetail = {
  info: { name: string; type?: string; config: Record<string, string> };
  status: { connector: { state: string; worker_id: string; trace?: string }; tasks: ConnectorTask[]; type?: string };
  topics: string[];
};
/** The `done` event of a message stream. */
export type MessagesDone = { cursor: Record<string, number>; more: boolean; partial: boolean; scanned: number };
export type Page<T> = { total: number; items: T[] };

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch('/api' + path, init);
  if (res.status === 401 && location.pathname !== '/login') {
    // Session missing or expired: sign in, then come back here.
    location.assign('/login?next=' + enc(location.pathname + location.search));
    return new Promise(() => {});
  }
  if (!res.ok) throw new Error((await res.json().catch(() => null))?.error ?? res.statusText);
  return res.headers.get('content-type')?.includes('json') ? res.json() : (undefined as T);
}

export function get<T>(path: string, params: Record<string, string | number | boolean | undefined> = {}): Promise<T> {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== '' && v !== false) qs.set(k, String(v));
  return request(path + (qs.size ? '?' + qs : ''));
}

export function post<T>(path: string, body?: unknown): Promise<T> {
  return request(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body ?? {}) });
}

async function send<T>(method: string, path: string, body?: unknown): Promise<T> {
  return request(path, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
}
export const put = <T>(path: string, body?: unknown) => send<T>('PUT', path, body);
export const patch = <T>(path: string, body?: unknown) => send<T>('PATCH', path, body);
export const del = <T>(path: string, body?: unknown) => send<T>('DELETE', path, body);

export const enc = encodeURIComponent;
