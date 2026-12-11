import { useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { connectorAction, type ConnectorDetail, createConnector, deleteConnector, enc, getConnector, getConnectorOffsets, getPluginConfig, listConnectClusters, listConnectors, listPlugins, putConnectorConfig, resetConnectorOffsets, restartTask, validateConnector } from '../api';
import { CodeInput, jsonProblem } from '../code';
import { Confirm, Drawer, Empty, Found, Field, Load, Mark, Notice, num, Page, saveCsv, Stat, type Status, Tabs, useReload, useTask } from '../ui';

const STATE: Record<string, Status> = { RUNNING: 'success', PAUSED: 'neutral', STOPPED: 'neutral', FAILED: 'danger', UNASSIGNED: 'warning', RESTARTING: 'running' };
const State = (props: { state: string | null | undefined }) => <Mark status={STATE[props.state ?? ''] ?? 'neutral'}>{props.state ?? 'UNKNOWN'}</Mark>;

/** Has the worker validate a config, and fails with what it objects to. */
async function validate(c: string, connect: string, name: string, config: object) {
  const found = await validateConnector({ path: { c, connect }, body: { ...config, name } });
  if (found.length) throw new Error(found.map((p) => p.name + ': ' + p.errors.join('; ')).join(' · '));
}

/** Inputs for a plugin's settings, kept in step with the JSON beside them: the JSON is what gets sent. */
function SettingsForm(props: { c: string; connect: string; config: string; onConfig: (text: string) => void }) {
  const parsed = () => {
    try {
      const v = JSON.parse(props.config);
      return v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, string>) : undefined;
    } catch {
      return undefined;
    }
  };
  const cls = () => parsed()?.['connector.class'] ?? '';
  const plugins = createMemo(() => listPlugins({ path: { c: props.c, connect: props.connect } }));
  const known = () => plugins().filter((p) => p.type === 'source' || p.type === 'sink');
  const settings = createMemo(() => (known().some((p) => p.class === cls()) ? getPluginConfig({ path: { c: props.c, connect: props.connect, class: cls() } }) : []));
  const [all, setAll] = createSignal(false);
  const set = (name: string, value: string) => {
    const next = { ...(parsed() ?? {}) };
    if (value === '') delete next[name];
    else next[name] = value;
    props.onConfig(JSON.stringify(next, null, 2));
  };
  const shown = () => settings().filter((s) => s.name !== 'connector.class' && s.name !== 'name' && (all() || s.required || s.importance === 'HIGH' || parsed()?.[s.name] !== undefined));
  return (
    <Show when={parsed()} fallback={<div class="meta">Fix the JSON to use the form.</div>}>
      <Field label="Plugin">
        <select aria-label="Plugin" value={cls()} onChange={(e) => set('connector.class', e.currentTarget.value)}>
          <option value="">Choose a plugin…</option>
          <For each={known()}>{(p) => <option value={p.class}>{p.class.split('.').pop()} ({p.type})</option>}</For>
          <Show when={cls() && !known().some((p) => p.class === cls())}><option value={cls()}>{cls()}</option></Show>
        </select>
      </Field>
      <Load>
        <For each={shown()}>
          {(s) => (
            <Field label={s.name + (s.required ? ' *' : '')} hint={[s.displayName, s.documentation].filter(Boolean).join(': ').slice(0, 240) || undefined}>
              <Show
                when={s.type === 'BOOLEAN'}
                fallback={<input type={s.type === 'PASSWORD' ? 'password' : 'text'} class="mono" aria-label={s.name} autocomplete="off" placeholder={s.defaultValue ?? ''} value={parsed()?.[s.name] ?? ''} onChange={(e) => set(s.name, e.currentTarget.value)} />}
              >
                <select aria-label={s.name} value={parsed()?.[s.name] ?? ''} onChange={(e) => set(s.name, e.currentTarget.value)}>
                  <option value="">Default{s.defaultValue ? ` (${s.defaultValue})` : ''}</option>
                  <option value="true">true</option>
                  <option value="false">false</option>
                </select>
              </Show>
            </Field>
          )}
        </For>
        <Show when={settings().length}>
          <label class="check"><input type="checkbox" checked={all()} onChange={(e) => setAll(e.currentTarget.checked)} />Show all {settings().length} settings</label>
        </Show>
      </Load>
    </Show>
  );
}

function Create(props: { c: string; onClose: () => void; onDone: (connect: string, name: string) => void }) {
  const clusters = createMemo(() => listConnectClusters({ path: { c: props.c } }));
  const [connect, setConnect] = createSignal<string>();
  const [name, setName] = createSignal('');
  const [config, setConfig] = createSignal('{\n  "connector.class": "",\n  "tasks.max": "1"\n}');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    const target = connect() ?? clusters()[0];
    const run = async () => {
      const parsed = JSON.parse(config());
      await validate(props.c, target, name().trim(), parsed);
      await createConnector({ path: { c: props.c, connect: target }, body: { name: name().trim(), config: parsed } });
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
        <Load><SettingsForm c={props.c} connect={connect() ?? clusters()[0]} config={config()} onConfig={setConfig} /></Load>
        <Field label="Config" hint="JSON object of string values; the form above edits it"><CodeInput label="Config" lang="json" rows={18} required problem={jsonProblem(config())} value={config()} onInput={setConfig} /></Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Create</button></div>
      </form>
    </Drawer>
  );
}

function Connectors(props: { c: string }) {
  const nav = useNavigate();
  const [version, reload] = useReload();
  const list = createMemo(() => (version(), listConnectors({ path: { c: props.c } })));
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
  const clusters = createMemo(() => listConnectClusters({ path: { c: props.c } }));
  const [connect, setConnect] = createSignal<string>();
  const plugins = createMemo(() => listPlugins({ path: { c: props.c, connect: connect() ?? clusters()[0] } }));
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

type Id = { c: string; connect: string; name: string };

function Config(props: { id: Id; d: ConnectorDetail; onDone: () => void }) {
  const [text, setText] = createSignal(JSON.stringify(props.d.info.config, null, 2));
  const task = useTask();
  const save = async (e: Event) => {
    e.preventDefault();
    const run = async () => {
      const parsed = JSON.parse(text());
      await validate(props.id.c, props.id.connect, props.d.info.name, parsed);
      await putConnectorConfig({ path: props.id, body: parsed });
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

function Offsets(props: { id: Id; state: string }) {
  const [version, reload] = useReload();
  const offsets = createMemo(() => (version(), getConnectorOffsets({ path: props.id })));
  const [resetting, setResetting] = createSignal(false);
  const text = (v: unknown) => (v == null ? '–' : Object.entries(v).map(([k, x]) => `${k}=${typeof x === 'object' ? JSON.stringify(x) : x}`).join(' '));
  return (
    <Load>
      <Show when={resetting()}>
        <Confirm title="Reset offsets" action="Reset" onClose={() => setResetting(false)} onConfirm={() => resetConnectorOffsets({ path: props.id }).then(reload)}>
          <div>The connector starts over from the beginning of its source, or of its topics. The worker only accepts this while the connector is stopped.</div>
        </Confirm>
      </Show>
      <div class="row">
        <span class="meta">{props.state === 'STOPPED' ? 'The connector is stopped; its offsets can be reset.' : 'Stop the connector to reset its offsets.'}</span>
        <span class="grow" />
        <button onClick={reload}>Refresh</button>
        <button disabled={props.state !== 'STOPPED'} onClick={() => setResetting(true)}>Reset offsets…</button>
      </div>
      <Show when={offsets().offsets.length} fallback={<Empty>No offsets yet. They appear once the connector has committed.</Empty>}>
        <table>
          <thead><tr><th>Partition</th><th>Offset</th></tr></thead>
          <tbody><For each={offsets().offsets}>{(o) => <tr><td class="mono">{text(o.partition)}</td><td class="mono">{text(o.offset)}</td></tr>}</For></tbody>
        </table>
      </Show>
    </Load>
  );
}

export function Connector() {
  const params = useParams();
  const nav = useNavigate();
  const base = () => `/c/${enc(params.c!)}/connect`;
  const id = (): Id => ({ c: params.c!, connect: params.connect!, name: params.name! });
  const [version, reload] = useReload();
  const d = createMemo(() => (version(), getConnector({ path: id() })));
  const [deleting, setDeleting] = createSignal(false);
  const [trace, setTrace] = createSignal<number>();
  const task = useTask();
  // Connect applies these asynchronously; look again shortly after.
  const act = (send: () => Promise<unknown>) => task.run(() => send().then(() => setTimeout(reload, 1000)));
  return (
    <Found crumbs={<a href={base()}>Kafka Connect</a>} title={params.name} ready={d}>
    <Page
      crumbs={<a href={base()}>Kafka Connect</a>}
      title={params.name}
      actions={
        <div class="row" style={{ margin: 0 }}>
          <For each={['pause', 'resume', 'stop', 'restart']}>{(a) => <button disabled={task.busy()} onClick={() => act(() => connectorAction({ path: { ...id(), action: a } }))}>{a[0].toUpperCase() + a.slice(1)}</button>}</For>
          <button disabled={task.busy()} title="Restarts only the connector or tasks that have failed" onClick={() => act(() => connectorAction({ path: { ...id(), action: 'restart-failed' } }))}>Restart failed</button>
          <button onClick={reload}>Refresh</button>
          <button onClick={() => setDeleting(true)}>Delete</button>
        </div>
      }
    >
      <Show when={deleting()}>
        <Confirm title="Delete connector" expect={params.name!} action="Delete" onClose={() => setDeleting(false)} onConfirm={() => deleteConnector({ path: id() }).then(() => nav(base()))}>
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
        <Tabs base={`${base()}/${enc(params.connect!)}/${enc(params.name!)}`} items={[['', 'Tasks'], ['config', 'Config'], ['topics', 'Topics'], ['offsets', 'Offsets']]} />
        <Show when={params.tab === 'offsets'}><Offsets id={id()} state={d().status.connector.state} /></Show>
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
                          <button disabled={task.busy()} onClick={() => act(() => restartTask({ path: { ...id(), task: t.id } }))}>Restart</button>{' '}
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
        <Show when={params.tab === 'config'}><Config id={id()} d={d()} onDone={reload} /></Show>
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
