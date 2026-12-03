export type ClusterRef = { name: string; bootstrap: string; schemaRegistry: boolean; connect: boolean; ksql: boolean };
export type ConnectorRow = { connect: string; name: string; kind: string | null; class: string | null; state: string | null; tasks: number; failedTasks: number; topics: string | null };
export type ConnectorTask = { id: number; state: string; worker_id: string; trace?: string };
export type ConnectorDetail = {
  info: { name: string; type?: string; config: Record<string, string> };
  status: { connector: { state: string; worker_id: string; trace?: string }; tasks: ConnectorTask[]; type?: string };
  topics: string[];
};
export type SchemaVersion = { subject: string; version: number; id: number; schemaType: string; schema: string; references: { name: string; subject: string; version: number }[] };
export type SchemaDetail = { subject: string; compatibility: string; versions: SchemaVersion[] };
export type Broker = { id: number; host: string; port: number; rack: string | null };
export type BrokerMetrics = { broker: number; error: string | null; series: number; bytesInPerSec: number | null; bytesOutPerSec: number | null };
export type Overview = { clusterId: string; controllerId: number; brokers: Broker[]; topics: number; groups: number };
export type TopicSummary = {
  name: string; internal: boolean; partitions: number; replicationFactor: number;
  outOfSyncReplicas: number; offlinePartitions: number; messages: number | null;
};
export type Partition = { id: number; leader: number | null; replicas: number[]; isr: number[]; startOffset: number | null; endOffset: number | null };
export type Topic = { name: string; internal: boolean; partitions: Partition[] };
export type Group = { id: string; groupType: string | null; state: string | null; coordinator: number };
export type GroupMember = { memberId: string; clientId: string; host: string; instanceId: string | null; assignments: { topic: string; partitions: number[] }[]; tasks?: MemberTasks };
export type GroupOffset = { topic: string; partition: number; offset: number | null; endOffset: number | null; lag: number | null; memberId: string | null };
export type GroupDetail = Group & { assignor: string | null; membersKnown: boolean; members: GroupMember[]; offsets: GroupOffset[]; topology?: Topology };
export type Subtopology = { id: string; sourceTopics: string[]; repartitionSourceTopics: string[]; repartitionSinkTopics: string[]; changelogTopics: string[] };
export type Topology = { epoch: number; subtopologies: Subtopology[] };
export type MemberTasks = { active: string[]; standby: string[]; warmup: string[]; reconciled: boolean; topologyEpoch: number };
export type Message = { partition: number; offset: number; timestamp: number; key: string | null; value: string | null; keySize: number; valueSize: number; headers: { key: string; value: string | null }[]; truncated: boolean; fallback: boolean };
export type MessagesDone = { cursor: Record<string, number>; more: boolean; partial: boolean; scanned: number };
export type ConfigEntry = { name: string; value: string | null; source: string; isDefault: boolean; readOnly: boolean; sensitive: boolean; doc: string | null };
export type LogDir = { broker: number; path: string; error: string | null; totalBytes: number | null; usableBytes: number | null; size: number; replicas: { topic: string; partition: number; size: number; offsetLag: number; future: boolean }[] };
export type Reassignment = { topic: string; partition: number; replicas: number[]; adding: number[]; removing: number[] };
export type Acl = { resourceType: string; resourceName: string; patternType: string; principal: string; host: string; operation: string; permission: string };
export type ScramUser = { name: string; credentials: { mechanism: string; iterations: number }[] };
export type Quota = { entity: Record<string, string | null>; values: Record<string, number> };
export type GroupLag = { lag: number; topics: Record<string, number> };
export type TopicGroup = { id: string; state: string | null; lag: number };
export type Page<T> = { total: number; items: T[] };

export type Me = { authEnabled: boolean; user: string | null; oidc: boolean };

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
