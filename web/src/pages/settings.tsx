import { createMemo, For, Show } from 'solid-js';
import { get } from '../api';
import { Load, Mark, Page } from '../ui';

type Endpoint = { url: string; username: string | null };
type Data = {
  listen: string;
  auth: { type: string; users?: string[]; tokens?: string[]; sessionTtlHours?: number; secureCookie?: boolean; sessionFile?: string | null };
  stats: { intervalSecs: number };
  audit: { console: boolean; cluster: string | null; topic: string | null };
  roles: { name: string; subjects: string[]; clusters: string[]; permissions: { resource: string; actions: string[]; pattern: string }[] }[];
  clusters: { name: string; bootstrap: string; sasl: { mechanism: string; username?: string; region?: string } | null; tls: boolean; messageBytesPerSec: number; maskingRules: number; schemaRegistry: Endpoint | null; connect: { name: string; url: string }[]; ksql: Endpoint | null }[];
};

export function Settings() {
  const s = createMemo(() => get<Data>('/settings'));
  return (
    <Page title="Settings">
      <div class="meta">The configuration in effect, from ottla.toml. Secrets are not shown. Edit the file and restart to change it.</div>
      <Load>
        <h2>Server</h2>
        <table>
          <tbody>
            <tr><th style={{ width: '220px' }}>Listen</th><td class="mono">{s().listen}</td></tr>
            <tr><th>Authentication</th><td>{s().auth.type}<Show when={s().auth.type === 'form'}> · session {s().auth.sessionTtlHours} h · {s().auth.sessionFile ? 'sessions kept in ' + s().auth.sessionFile : 'sessions in memory'}{s().auth.secureCookie ? ' · secure cookie' : ''}</Show></td></tr>
            <Show when={s().auth.users}><tr><th>Users</th><td class="mono">{s().auth.users!.join(', ') || '–'}</td></tr></Show>
            <Show when={s().auth.tokens}><tr><th>API tokens</th><td class="mono">{s().auth.tokens!.join(', ') || '–'}</td></tr></Show>
            <tr><th>Stats sampling</th><td>{s().stats.intervalSecs ? `every ${s().stats.intervalSecs} s` : 'off'}</td></tr>
            <tr><th>Audit</th><td>{[s().audit.console && 'log', s().audit.topic && `topic ${s().audit.cluster}/${s().audit.topic}`].filter(Boolean).join(' · ') || 'off'}</td></tr>
          </tbody>
        </table>
        <h2>Clusters</h2>
        <table>
          <thead><tr><th>Name</th><th>Bootstrap</th><th>Security</th><th>Schema Registry</th><th>Kafka Connect</th><th>ksqlDB</th><th class="num">Masking rules</th></tr></thead>
          <tbody>
            <For each={s().clusters}>
              {(c) => (
                <tr>
                  <td><a href={`/c/${encodeURIComponent(c.name)}`}>{c.name}</a></td>
                  <td class="mono">{c.bootstrap}</td>
                  <td>{[c.sasl && `${c.sasl.mechanism}${c.sasl.username ? ' as ' + c.sasl.username : ''}`, c.tls && 'TLS'].filter(Boolean).join(' + ') || 'plaintext'}</td>
                  <td class="mono">{c.schemaRegistry?.url ?? '–'}</td>
                  <td class="mono">{c.connect.map((k) => `${k.name} ${k.url}`).join(', ') || '–'}</td>
                  <td class="mono">{c.ksql?.url ?? '–'}</td>
                  <td class="num">{c.maskingRules}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
        <h2>Roles</h2>
        <Show when={s().roles.length} fallback={<div class="meta">{s().auth.type === 'disabled' ? 'Authentication is off, so everyone can do everything.' : 'No roles: nobody can see anything.'}</div>}>
          <table>
            <thead><tr><th>Role</th><th>Subjects</th><th>Clusters</th><th>Permissions</th></tr></thead>
            <tbody>
              <For each={s().roles}>
                {(r) => (
                  <tr>
                    <td>{r.name}</td>
                    <td class="mono">{r.subjects.join(', ')}</td>
                    <td class="mono">{r.clusters.join(', ')}</td>
                    <td><For each={r.permissions}>{(p) => <div><Mark>{p.resource}</Mark> <span class="mono">{p.pattern}</span> · {p.actions.join(', ')}</div>}</For></td>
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
