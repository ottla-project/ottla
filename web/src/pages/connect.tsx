import { useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { type ConnectorDetail, type ConnectorRow, del, enc, get, post, put } from '../api';
import { CodeInput, jsonProblem } from '../code';
import type { ConfigProblem, ConnectorPlugin } from '../api.gen';
import { Confirm, Drawer, Empty, Found, Field, Load, Mark, Notice, num, Page, saveCsv, Stat, type Status, Tabs, useReload, useTask } from '../ui';

const STATE: Record<string, Status> = { RUNNING: 'success', PAUSED: 'neutral', STOPPED: 'neutral', FAILED: 'danger', UNASSIGNED: 'warning', RESTARTING: 'running' };
const State = (props: { state: string | null | undefined }) => <Mark status={STATE[props.state ?? ''] ?? 'neutral'}>{props.state ?? 'UNKNOWN'}</Mark>;

/** Has the worker validate a config, and fails with what it objects to. */
async function validate(base: string, name: string, config: object) {
  const found = await post<ConfigProblem[]>(base + '/validate', { ...config, name });
  if (found.length) throw new Error(found.map((p) => p.name + ': ' + p.errors.join('; ')).join(' · '));
}

function Create(props: { c: string; onClose: () => void; onDone: (connect: string, name: string) => void }) {
  const clusters = createMemo(() => get<string[]>(`/clusters/${enc(props.c)}/connect-clusters`));
  const [connect, setConnect] = createSignal<string>();
  const [name, setName] = createSignal('');
  const [config, setConfig] = createSignal('{\n  "connector.class": "",\n  "tasks.max": "1"\n}');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    const target = connect() ?? clusters()[0];
    const base = `/clusters/${enc(props.c)}/connect/${enc(target)}`;
    const run = async () => {
      const parsed = JSON.parse(config());
      await validate(base, name().trim(), parsed);
      await post(base + '/connectors', { name: name().trim(), config: parsed });
    };
    if (await task.run(run)) props.onDone(target, name().trim());
  };
  return (
    <Drawer title="Create connector" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Load>
          <Field label="Connect cluster">
            <select value={connect() ?? clusters()[0]} onChange={(e) => setConnect(e.currentTarget.value)}>
              <For each={clusters()}>{(n) => <option value={n}>{n}</option>}</For>
            </select>
          </Field>
        </Load>
        <Field label="Name"><input type="text" class="mono" required autofocus value={name()} onInput={(e) => setName(e.currentTarget.value)} /></Field>
        <Field label="Config" hint="JSON object of string values"><CodeInput label="Config" lang="json" rows={18} required problem={jsonProblem(config())} value={config()} onInput={setConfig} /></Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Create</button></div>
      </form>
    </Drawer>
  );
}

function Connectors(props: { c: string }) {
  const nav = useNavigate();
  const [version, reload] = useReload();
  const list = createMemo(() => (version(), get<{ connectors: ConnectorRow[]; errors: [string, string][] }>(`/clusters/${enc(props.c)}/connect`)));
  const [q, setQ] = createSignal('');
  const [creating, setCreating] = createSignal(false);
  const shown = () => list().connectors.filter((r) => r.name.toLowerCase().includes(q().toLowerCase()));
  return (
    <>
      <div class="row">
        <input type="search" placeholder="Search name" aria-label="Search name" style={{ width: '260px' }} value={q()} onInput={(e) => setQ(e.currentTarget.value)} />
        <button onClick={reload}>Refresh</button>
        <span class="grow" />
        <button onClick={() => saveCsv('connectors-' + props.c, ['name', 'connect', 'type', 'class', 'topics', 'state', 'tasks', 'failed_tasks'], shown().map((r) => [r.name, r.connect, r.kind, r.class, r.topics, r.state, r.tasks, r.failedTasks]))}>Export CSV</button>
        <button class="primary" onClick={() => setCreating(true)}>Create connector</button>
      </div>
      <Show when={creating()}>
        <Create c={props.c} onClose={() => setCreating(false)} onDone={(connect, name) => nav(`/c/${enc(props.c)}/connect/${enc(connect)}/${enc(name)}`)} />
      </Show>
      <Load>
        <For each={list().errors}>{([name, error]) => <div class="notice danger">Connect cluster {name}: {error}</div>}</For>
        <Show when={shown().length} fallback={<Empty>No connectors match.</Empty>}>
          <table>
            <thead><tr><th>Name</th><th>Connect</th><th>Type</th><th>Class</th><th>Topics</th><th>State</th><th class="num">Tasks</th></tr></thead>
            <tbody>
              <For each={shown()}>
                {(r) => (
                  <tr>
                    <td><a href={`/c/${enc(props.c)}/connect/${enc(r.connect)}/${enc(r.name)}`}>{r.name}</a></td>
                    <td>{r.connect}</td>
                    <td>{r.kind ?? '–'}</td>
                    <td class="mono">{r.class?.split('.').pop() ?? '–'}</td>
                    <td class="mono clip" style={{ 'max-width': '240px' }}>{r.topics ?? '–'}</td>
                    <td><State state={r.state} /></td>
                    <td class="num">{num(r.tasks)} <Show when={r.failedTasks}><Mark status="danger">{r.failedTasks} failed</Mark></Show></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Load>
    </>
  );
}


function Plugins(props: { c: string }) {
  const clusters = createMemo(() => get<string[]>(`/clusters/${enc(props.c)}/connect-clusters`));
  const [connect, setConnect] = createSignal<string>();
  const plugins = createMemo(() => get<ConnectorPlugin[]>(`/clusters/${enc(props.c)}/connect/${enc(connect() ?? clusters()[0])}/plugins`));
  return (
    <Load>
      <div class="row">
        <select aria-label="Connect cluster" value={connect() ?? clusters()[0]} onChange={(e) => setConnect(e.currentTarget.value)}>
          <For each={clusters()}>{(n) => <option value={n}>{n}</option>}</For>
        </select>
      </div>
      <Load>
        <table>
          <thead><tr><th>Class</th><th>Type</th><th>Version</th></tr></thead>
          <tbody><For each={plugins()}>{(p) => <tr><td class="mono">{p.class}</td><td>{p.type}</td><td class="mono">{p.version ?? '–'}</td></tr>}</For></tbody>
        </table>
      </Load>
    </Load>
  );
}

/** `/connect`, `/connect/~plugins` */
export function Connect() {
  const params = useParams();
  return (
    <Page crumbs={params.c} title="Kafka Connect">
      <Tabs base={`/c/${enc(params.c!)}/connect`} items={[['', 'Connectors'], ['~plugins', 'Plugins']]} />
      <Show when={params.tab === '~plugins'} fallback={<Connectors c={params.c!} />}><Plugins c={params.c!} /></Show>
    </Page>
  );
}

function Config(props: { path: string; d: ConnectorDetail; onDone: () => void }) {
  const [text, setText] = createSignal(JSON.stringify(props.d.info.config, null, 2));
  const task = useTask();
  const save = async (e: Event) => {
    e.preventDefault();
    const run = async () => {
      const parsed = JSON.parse(text());
      await validate(props.path.replace(/\/connectors\/[^/]+$/, ''), props.d.info.name, parsed);
      await put(props.path + '/config', parsed);
    };
    if (await task.run(run)) props.onDone();
  };
  return (
    <form onSubmit={save}>
      <div class="meta">Secrets show as ******; left that way they keep their stored value.</div>
      <CodeInput label="Config" lang="json" rows={24} required problem={jsonProblem(text())} value={text()} onInput={setText} />
      <Notice error={task.error()} />
      <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Save config</button></div>
    </form>
  );
}

export function Connector() {
  const params = useParams();
  const nav = useNavigate();
  const base = () => `/c/${enc(params.c!)}/connect`;
  const path = () => `/clusters/${enc(params.c!)}/connect/${enc(params.connect!)}/connectors/${enc(params.name!)}`;
  const [version, reload] = useReload();
  const d = createMemo(() => (version(), get<ConnectorDetail>(path())));
  const [deleting, setDeleting] = createSignal(false);
  const [trace, setTrace] = createSignal<number>();
  const task = useTask();
  // Connect applies these asynchronously; look again shortly after.
  const act = (suffix: string) => task.run(() => post(path() + suffix).then(() => setTimeout(reload, 1000)));
  return (
    <Found crumbs={<a href={base()}>Kafka Connect</a>} title={params.name} ready={d}>
    <Page
      crumbs={<a href={base()}>Kafka Connect</a>}
      title={params.name}
      actions={
        <div class="row" style={{ margin: 0 }}>
          <For each={['pause', 'resume', 'stop', 'restart']}>{(a) => <button disabled={task.busy()} onClick={() => act('/' + a)}>{a[0].toUpperCase() + a.slice(1)}</button>}</For>
          <button onClick={reload}>Refresh</button>
          <button onClick={() => setDeleting(true)}>Delete</button>
        </div>
      }
    >
      <Show when={deleting()}>
        <Confirm title="Delete connector" expect={params.name!} action="Delete" onClose={() => setDeleting(false)} onConfirm={() => del(path()).then(() => nav(base()))}>
          <div>Stops the connector and removes its config. Its offsets stay in Kafka.</div>
        </Confirm>
      </Show>
      <Notice error={task.error()} />
      <Load>
        <div class="stats">
          <Stat label="State" value={<State state={d().status.connector.state} />} />
          <Stat label="Type" value={d().status.type ?? d().info.type ?? '–'} />
          <Stat label="Tasks" value={num(d().status.tasks.length)} />
          <Stat label="Failed tasks" value={num(d().status.tasks.filter((t) => t.state === 'FAILED').length)} />
        </div>
        <div class="meta">{d().info.config['connector.class']} · worker {d().status.connector.worker_id} · connect {params.connect}</div>
        <Show when={d().status.connector.trace}><pre>{d().status.connector.trace}</pre></Show>
        <Tabs base={`${base()}/${enc(params.connect!)}/${enc(params.name!)}`} items={[['', 'Tasks'], ['config', 'Config'], ['topics', 'Topics']]} />
        <Show when={!params.tab}>
          <Show when={d().status.tasks.length} fallback={<Empty>No tasks. A paused or stopped connector has none.</Empty>}>
            <table>
              <thead><tr><th class="num">Task</th><th>State</th><th>Worker</th><th /></tr></thead>
              <tbody>
                <For each={d().status.tasks}>
                  {(t) => (
                    <>
                      <tr>
                        <td class="num">{t.id}</td>
                        <td><State state={t.state} /></td>
                        <td class="mono">{t.worker_id}</td>
                        <td>
                          <button disabled={task.busy()} onClick={() => act(`/tasks/${t.id}/restart`)}>Restart</button>{' '}
                          <Show when={t.trace}><button onClick={() => setTrace(trace() === t.id ? undefined : t.id)}>Trace</button></Show>
                        </td>
                      </tr>
                      <Show when={trace() === t.id}><tr class="detail"><td colspan="4"><pre>{t.trace}</pre></td></tr></Show>
                    </>
                  )}
                </For>
              </tbody>
            </table>
          </Show>
        </Show>
        <Show when={params.tab === 'config'}><Config path={path()} d={d()} onDone={reload} /></Show>
        <Show when={params.tab === 'topics'}>
          <Show when={d().topics.length} fallback={<Empty>No topics used yet.</Empty>}>
            <table>
              <thead><tr><th>Topic</th></tr></thead>
              <tbody><For each={d().topics}>{(t) => <tr><td><a href={`/c/${enc(params.c!)}/topics/${enc(t)}`}>{t}</a></td></tr>}</For></tbody>
            </table>
          </Show>
        </Show>
      </Load>
    </Page>
    </Found>
  );
}
