import { createMemo, createSignal, For, Show } from 'solid-js';
import { get, post, put } from '../api';
import type { Applied, ConfigCheck, ConfigFile } from '../api.gen';
import { Confirm, Drawer, Field, Load, Mark, Notice, Page, useReload, useTask } from '../ui';

type Endpoint = { url: string; username: string | null };
type Data = {
  listen: string;
  dynamicConfig: boolean;
  auth: { type: string; users?: string[]; tokens?: string[]; sessionTtlHours?: number; secureCookie?: boolean; sessionFile?: string | null };
  stats: { intervalSecs: number };
  odd: { url: string; topics: string; intervalSecs: number } | null;
  audit: { console: boolean; cluster: string | null; topic: string | null };
  roles: { name: string; subjects: string[]; clusters: string[]; permissions: { resource: string; actions: string[]; pattern: string }[] }[];
  clusters: { name: string; bootstrap: string; sasl: { mechanism: string; username?: string; region?: string } | null; tls: boolean; messageBytesPerSec: number; maskingRules: number; schemaRegistry: Endpoint | null; connect: { name: string; url: string }[]; ksql: Endpoint | null }[];
};

/** A TOML basic string. */
const str = (v: string) => JSON.stringify(v);

/** The wizard: a form that writes one `[[clusters]]` block. */
function AddCluster(props: { onAdd: (toml: string) => void; onClose: () => void }) {
  const [sasl, setSasl] = createSignal('');
  const submit = (e: SubmitEvent) => {
    e.preventDefault();
    const f = new FormData(e.currentTarget as HTMLFormElement);
    const v = (k: string) => String(f.get(k) ?? '').trim();
    const lines = ['[[clusters]]', 'name = ' + str(v('name')), 'bootstrap = ' + str(v('bootstrap'))];
    if (v('registry')) lines.push('schema_registry = { url = ' + str(v('registry')) + ' }');
    if (v('ksql')) lines.push('ksql = { url = ' + str(v('ksql')) + ' }');
    if (sasl()) {
      lines.push('[clusters.sasl]', 'mechanism = ' + str(sasl()));
      if (sasl() === 'aws-msk-iam') lines.push('region = ' + str(v('region')));
      else if (sasl() === 'oauthbearer') lines.push('token_file = ' + str(v('tokenFile')));
      else lines.push('username = ' + str(v('username')), 'password = ' + str(v('password')));
    }
    if (f.get('tls')) lines.push('[clusters.tls]', ...(v('ca') ? ['ca_cert = ' + str(v('ca'))] : []));
    if (v('connect')) lines.push('[[clusters.connect]]', 'name = "main"', 'url = ' + str(v('connect')));
    if (v('metricsPort')) lines.push('[clusters.metrics]', 'port = ' + Number(v('metricsPort')));
    props.onAdd(lines.join('\n') + '\n');
    props.onClose();
  };
  return (
    <Drawer title="Add cluster" onClose={props.onClose}>
      <form class="form" onSubmit={submit}>
        <Field label="Name"><input type="text" name="name" required autofocus /></Field>
        <Field label="Bootstrap servers" hint="host:port, comma-separated"><input type="text" class="mono" name="bootstrap" required /></Field>
        <Field label="Authentication">
          <select value={sasl()} onChange={(e) => setSasl(e.currentTarget.value)}>
            <option value="">None</option>
            <option value="plain">SASL PLAIN</option>
            <option value="scram-sha-256">SCRAM-SHA-256</option>
            <option value="scram-sha-512">SCRAM-SHA-512</option>
            <option value="oauthbearer">OAUTHBEARER (token file)</option>
            <option value="aws-msk-iam">AWS MSK IAM</option>
          </select>
        </Field>
        <Show when={['plain', 'scram-sha-256', 'scram-sha-512'].includes(sasl())}>
          <Field label="Username"><input type="text" name="username" required /></Field>
          <Field label="Password" hint={'${NAME} reads an environment variable of the server, which keeps the secret out of the file'}><input type="text" class="mono" name="password" required placeholder={'${KAFKA_PASSWORD}'} /></Field>
        </Show>
        <Show when={sasl() === 'oauthbearer'}><Field label="Token file"><input type="text" class="mono" name="tokenFile" required /></Field></Show>
        <Show when={sasl() === 'aws-msk-iam'}><Field label="Region" hint="Credentials come from the AWS_* environment variables"><input type="text" name="region" required /></Field></Show>
        <label class="row"><input type="checkbox" name="tls" /> TLS</label>
        <Field label="CA certificate" hint="Path on the server; system roots when empty"><input type="text" class="mono" name="ca" /></Field>
        <Field label="Schema Registry URL"><input type="url" class="mono" name="registry" /></Field>
        <Field label="Kafka Connect URL"><input type="url" class="mono" name="connect" /></Field>
        <Field label="ksqlDB URL"><input type="url" class="mono" name="ksql" /></Field>
        <Field label="Broker metrics port" hint="A Prometheus endpoint on each broker, such as a JMX exporter"><input type="number" name="metricsPort" min="1" max="65535" /></Field>
        <div class="row"><button type="submit" class="primary">Add to configuration</button></div>
      </form>
    </Drawer>
  );
}

function Editor(props: { onApplied: () => void }) {
  const file = createMemo(() => get<ConfigFile>('/settings/config'));
  // Undefined until edited, so the loaded text shows through.
  const [draft, setDraft] = createSignal<string>();
  const text = () => draft() ?? file().text;
  const [adding, setAdding] = createSignal(false);
  const [confirming, setConfirming] = createSignal(false);
  const [result, setResult] = createSignal<ConfigCheck>();
  const [applied, setApplied] = createSignal<Applied>();
  const task = useTask();
  const check = () => task.run(async () => setResult(await post<ConfigCheck>('/settings/config/check', { text: text() })));
  const apply = async () => {
    setApplied(await put<Applied>('/settings/config', { text: text() }));
    props.onApplied();
  };
  return (
    <Load>
      <Show when={adding()}><AddCluster onClose={() => setAdding(false)} onAdd={(toml) => setDraft(text().replace(/\n*$/, '\n\n') + toml)} /></Show>
      <Show when={confirming()}>
        <Confirm title="Save and apply" action="Apply" onClose={() => setConfirming(false)} onConfirm={apply}>
          <div>Replaces <span class="mono">{file().path}</span> and puts it in effect now. The previous file is kept beside it as .bak. A mistake in the auth or roles sections can lock you out.</div>
        </Confirm>
      </Show>
      <div class="form">
        <textarea class="mono" rows="24" spellcheck={false} value={text()} onInput={(e) => (setResult(undefined), setDraft(e.currentTarget.value))} />
        <Notice error={task.error() ?? result()?.error ?? undefined} />
        <Show when={result()}>
          {(r) => (
            <div class="notice">
              <Show when={!r().error}>The configuration parses. </Show>
              <For each={r().clusters}>{(c) => <div><Mark status={c.error ? 'danger' : 'success'}>{c.name}</Mark> {c.error ?? 'reachable'}</div>}</For>
            </div>
          )}
        </Show>
        <Show when={applied()}>{(a) => <div class="notice">Applied.{a().restartNeeded ? ' The listen address changed; restart the server for that.' : ''}</div>}</Show>
        <div class="row">
          <button type="button" onClick={() => setAdding(true)}>Add cluster…</button>
          <button type="button" disabled={task.busy()} onClick={check}>Check</button>
          <button type="button" class="primary" disabled={draft() === undefined} onClick={() => setConfirming(true)}>Save and apply…</button>
        </div>
      </div>
    </Load>
  );
}

export function Settings() {
  const [version, reload] = useReload();
  const s = createMemo(() => (version(), get<Data>('/settings')));
  return (
    <Page title="Settings">
      <div class="meta">The configuration in effect, from ottla.toml. Secrets are not shown.</div>
      <Load>
        <h2>Edit</h2>
        <Show when={s().dynamicConfig && s().auth.type !== 'disabled'} fallback={<div class="meta">Editing here is off. It needs <span class="mono">dynamic_config = true</span> and an <span class="mono">[auth]</span> block in the file; otherwise edit the file and restart.</div>}>
          <Editor onApplied={reload} />
        </Show>
        <h2>Server</h2>
        <table>
          <tbody>
            <tr><th style={{ width: '220px' }}>Listen</th><td class="mono">{s().listen}</td></tr>
            <tr><th>Authentication</th><td>{s().auth.type}<Show when={s().auth.type === 'form'}> · session {s().auth.sessionTtlHours} h · {s().auth.sessionFile ? 'sessions kept in ' + s().auth.sessionFile : 'sessions in memory'}{s().auth.secureCookie ? ' · secure cookie' : ''}</Show></td></tr>
            <Show when={s().auth.users}><tr><th>Users</th><td class="mono">{s().auth.users!.join(', ') || '–'}</td></tr></Show>
            <Show when={s().auth.tokens}><tr><th>API tokens</th><td class="mono">{s().auth.tokens!.join(', ') || '–'}</td></tr></Show>
            <tr><th>Stats sampling</th><td>{s().stats.intervalSecs ? `every ${s().stats.intervalSecs} s` : 'off'}</td></tr>
            <Show when={s().odd}>{(o) => <tr><th>OpenDataDiscovery</th><td><span class="mono">{o().url}</span> · topics <span class="mono">{o().topics}</span> · {o().intervalSecs ? `every ${o().intervalSecs} s` : 'off'}</td></tr>}</Show>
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
