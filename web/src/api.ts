import { createSignal } from 'solid-js';
import { BASE, strip } from './base';
// Wire types come from the server's OpenAPI document; regenerate with `pnpm gen:api`.
export type {
  Acl, Broker, ClusterRef, ConfigEntry, ConnectorDetail, ConnectorRow, ConnectorTask, Group, GroupDetail, GroupLag, GroupMember, GroupOffset, LogDir, Me, MemberTasks, Message,
  ActiveProducer, BrokerLoad, Feature, PlannedMove, Quorum, QuorumMember, TopicConnector,
  MessageHit, Overview, Partition, Quota, Reassignment, SchemaDetail, SchemaVersion, ScramUser, Subtopology, Topic, TopicGroup, TopicSummary, Topology,
} from './api.gen';
export type { BrokerSummary as BrokerMetrics } from './api.gen';

/** The `done` event of a message stream. */
export type MessagesDone = { cursor: Record<string, number>; more: boolean; partial: boolean; scanned: number };
export type Page<T> = { total: number; items: T[] };

/** The last change the server refused for want of permission: it can be asked for instead. */
export type Denied = { method: string; path: string; body?: unknown };
export const [denied, setDenied] = createSignal<Denied>();

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(BASE + '/api' + path, init);
  if (res.status === 403 && init?.method && init.method !== 'GET' && path.startsWith('/clusters/')) {
    const error: string = (await res.clone().json().catch(() => null))?.error ?? '';
    // A read-only cluster refuses everyone, so there is nobody to ask.
    if (!error.includes('read-only')) setDenied({ method: init.method, path, body: typeof init.body === 'string' ? JSON.parse(init.body) : undefined });
  }
  if (res.status === 401 && strip(location.pathname) !== '/login') {
    // Session missing or expired: sign in, then come back here.
    location.assign(BASE + '/login?next=' + enc(strip(location.pathname) + location.search));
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
