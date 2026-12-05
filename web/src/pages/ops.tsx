import { useParams } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { enc, get } from '../api';
import type { AlertRule, AuditEntry, Health as Report } from '../api.gen';
import { Empty, Load, Mark, num, Page, saveCsv, Stat, type Status, time, useReload, useSearch } from '../ui';

const SEVERITY: Record<string, Status> = { critical: 'danger', warning: 'warning', info: 'neutral' };
const CHECKS: Record<string, string> = {
  offline: 'Offline partitions', under_replicated: 'Under-replicated', unreplicated: 'Not replicated', min_isr: 'min.insync.replicas',
  unclean_election: 'Unclean leader election', empty: 'Empty', idle: 'Idle',
};

/** What looks wrong or risky in a cluster's topics. */
export function Health() {
  const params = useParams();
  const [version, reload] = useReload();
  const [sp, setSp] = useSearch();
  const report = createMemo(() => (version(), get<Report>(`/clusters/${enc(params.c!)}/health`)));
  const count = (s: string) => report().findings.filter((f) => f.severity === s).length;
  const shown = () => report().findings.filter((f) => !sp().get('severity') || f.severity === sp().get('severity'));
  return (
    <Page crumbs={params.c} title="Health" actions={<button onClick={reload}>Check again</button>}>
      <Load>
        <div class="stats">
          <Stat label="Critical" value={num(count('critical'))} />
          <Stat label="Warnings" value={num(count('warning'))} />
          <Stat label="Notes" value={num(count('info'))} />
          <Stat label="Topics checked" title="Replication is checked for every topic; settings for the first 200 that are not internal" value={`${num(report().topics)} · ${num(report().configsRead)} with settings`} />
        </div>
        <div class="row">
          <select aria-label="Severity" value={sp().get('severity') ?? ''} onChange={(e) => setSp({ severity: e.currentTarget.value || undefined })}>
            <option value="">All findings</option>
            <option value="critical">Critical</option>
            <option value="warning">Warnings</option>
            <option value="info">Notes</option>
          </select>
        </div>
        <Show when={shown().length} fallback={<Empty>{report().findings.length ? 'No findings of this severity.' : 'Nothing to report. Replication and durability settings look sound.'}</Empty>}>
          <table>
            <thead><tr><th>Severity</th><th>Check</th><th>Topic</th><th>Finding</th></tr></thead>
            <tbody>
              <For each={shown()}>
                {(f) => (
                  <tr>
                    <td><Mark status={SEVERITY[f.severity]}>{f.severity}</Mark></td>
                    <td>{CHECKS[f.check] ?? f.check}</td>
                    <td><a href={`/c/${enc(params.c!)}/topics/${enc(f.topic)}`}>{f.topic}</a></td>
                    <td>{f.detail}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Load>
    </Page>
  );
}

const KINDS: Record<string, (r: AlertRule) => string> = {
  group_lag: (r) => `Lag of ${r.group ? 'groups ' + r.group : 'any group'} above ${num(r.threshold)}`,
  under_replicated: (r) => `More than ${num(r.threshold)} replicas out of sync`,
  offline_partitions: (r) => `More than ${num(r.threshold)} partitions offline`,
  brokers_below: (r) => `Fewer than ${num(r.threshold)} brokers up`,
};

/** The alert rules of the configuration, and what each has firing. */
export function Alerts() {
  const [version, reload] = useReload();
  const rules = createMemo(() => (version(), get<AlertRule[]>('/alerts')));
  return (
    <Page title="Alerts" actions={<button onClick={reload}>Refresh</button>}>
      <Load>
        <Show when={rules().length} fallback={<Empty>No alert rules. Add [[alerts]] to the configuration: a name, a cluster, a kind, a threshold and a webhook.</Empty>}>
          <table>
            <thead><tr><th>Rule</th><th>Cluster</th><th>Condition</th><th>Sent to</th><th>State</th></tr></thead>
            <tbody>
              <For each={rules()}>
                {(r) => (
                  <tr>
                    <td>{r.name}</td>
                    <td><a href={`/c/${enc(r.cluster)}`}>{r.cluster}</a></td>
                    <td>{KINDS[r.kind]?.(r) ?? r.kind}</td>
                    <td>{r.webhook ? 'Webhook' : <span class="meta">Log only</span>}</td>
                    <td>
                      <Show when={r.firing.length} fallback={<Mark status="success">OK</Mark>}>
                        <For each={r.firing}>
                          {(f) => (
                            <div>
                              <Mark status="danger">Firing</Mark>{' '}
                              <Show when={f.subject}><a class="mono" href={`/c/${enc(r.cluster)}/groups/${enc(f.subject)}`}>{f.subject}</a>{' '}</Show>
                              {num(f.value)} <span class="meta">since {time(f.since)}</span>
                            </div>
                          )}
                        </For>
                      </Show>
                    </td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <div class="meta">Rules are checked on every stats round.</div>
        </Show>
      </Load>
    </Page>
  );
}

/** Who tried what, as far back as this server remembers. */
export function Audit() {
  const [version, reload] = useReload();
  const [sp, setSp] = useSearch();
  const entries = createMemo(() => (version(), get<AuditEntry[]>('/audit', { q: sp().get('q') ?? '', denied: sp().get('denied') ? true : undefined, limit: 500 })));
  let timer: ReturnType<typeof setTimeout> | undefined;
  const search = (q: string) => {
    clearTimeout(timer);
    timer = setTimeout(() => setSp({ q: q || undefined }), 200);
  };
  const columns = ['ts', 'user', 'cluster', 'resource', 'action', 'name', 'allowed'] as const;
  return (
    <Page title="Audit log" actions={<button onClick={reload}>Refresh</button>}>
      <div class="row">
        <input type="search" placeholder="Search user, resource, action or name" aria-label="Search" style={{ width: '320px' }} value={sp().get('q') ?? ''} onInput={(e) => search(e.currentTarget.value)} />
        <label class="check"><input type="checkbox" checked={!!sp().get('denied')} onChange={(e) => setSp({ denied: e.currentTarget.checked ? '1' : undefined })} />Refused only</label>
        <span class="grow" />
        <Load><button onClick={() => saveCsv('audit', [...columns], entries().map((e) => columns.map((k) => (k === 'ts' ? new Date(e.ts).toISOString() : e[k]))))}>Export CSV</button></Load>
      </div>
      <Load>
        <Show when={entries().length} fallback={<Empty>No records match. The server keeps the newest 5,000 since it started.</Empty>}>
          <table>
            <thead><tr><th>Time</th><th>User</th><th>Cluster</th><th>Resource</th><th>Action</th><th>Name</th><th>Result</th></tr></thead>
            <tbody>
              <For each={entries()}>
                {(e) => (
                  <tr>
                    <td class="mono" style={{ 'white-space': 'nowrap' }}>{time(e.ts)}</td>
                    <td class="mono">{e.user}</td>
                    <td>{e.cluster || '–'}</td>
                    <td>{e.resource}</td>
                    <td>{e.action}</td>
                    <td class="mono">{e.name || '–'}</td>
                    <td><Mark status={e.allowed ? 'success' : 'danger'}>{e.allowed ? 'Allowed' : 'Refused'}</Mark></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <div class="meta">The newest {num(entries().length)}. Older records are in the audit topic or the log, where those are configured.</div>
        </Show>
      </Load>
    </Page>
  );
}
