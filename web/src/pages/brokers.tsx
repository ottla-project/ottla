import { useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { type BrokerMetrics, enc, get, type LogDir, type Overview, post, type Reassignment } from '../api';
import { ConfigTable } from '../config';
import { bytes, Drawer, Empty, Field, Found, Load, Mark, Notice, num, onKey, Page, Tabs, useReload, useTask } from '../ui';

function List(props: { c: string }) {
  const o = createMemo(() => get<Overview>('/clusters/' + enc(props.c)));
  // Empty unless the cluster's brokers are scraped ([clusters.metrics]).
  const scraped = createMemo(() => get<BrokerMetrics[]>(`/clusters/${enc(props.c)}/broker-metrics`));
  const of = (id: number) => scraped().find((m) => m.broker === id);
  const rate = (v: number | null | undefined) => (v == null ? '–' : bytes(Math.round(v)) + '/s');
  return (
    <Load>
      <table>
        <thead><tr><th class="num">ID</th><th>Host</th><th>Rack</th><th>Role</th><Show when={scraped().length}><th class="num">Bytes in</th><th class="num">Bytes out</th><th>Metrics</th></Show></tr></thead>
        <tbody>
          <For each={o().brokers}>
            {(b) => (
              <tr>
                <td class="num"><a href={`/c/${enc(props.c)}/brokers/${b.id}`}>{b.id}</a></td>
                <td class="mono">{b.host}:{b.port}</td>
                <td>{b.rack ?? '–'}</td>
                <td>{b.id === o().controllerId ? <Mark>controller</Mark> : ''}</td>
                <Show when={scraped().length}>
                  <td class="num">{rate(of(b.id)?.bytesInPerSec)}</td>
                  <td class="num">{rate(of(b.id)?.bytesOutPerSec)}</td>
                  <td>{of(b.id)?.error ? <Mark status="danger">{of(b.id)!.error}</Mark> : `${num(of(b.id)?.series)} series`}</td>
                </Show>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </Load>
  );
}

function LogDirs(props: { c: string; broker?: number }) {
  const all = createMemo(() => get<LogDir[]>(`/clusters/${enc(props.c)}/log-dirs`));
  const dirs = () => all().filter((d) => props.broker === undefined || d.broker === props.broker);
  const [open, setOpen] = createSignal<string>();
  const id = (d: LogDir) => d.broker + ':' + d.path;
  const toggle = (d: LogDir) => setOpen(open() === id(d) ? undefined : id(d));
  return (
    <Load>
      <Show when={dirs().length} fallback={<Empty>No log directories reported.</Empty>}>
        <table>
          <thead><tr><th class="num">Broker</th><th>Path</th><th class="num">Replicas</th><th class="num">Used by replicas</th><th class="num">Free</th><th class="num">Total</th></tr></thead>
          <tbody>
            <For each={dirs()}>
              {(d) => (
                <>
                  <tr class={['clickable', { open: open() === id(d) }]} tabindex="0" aria-expanded={open() === id(d) ? 'true' : 'false'} onClick={() => toggle(d)} onKeyDown={onKey(() => toggle(d))}>
                    <td class="num">{d.broker}</td>
                    <td class="mono">{d.path || '–'} <Show when={d.error}><Mark status="danger">{d.error}</Mark></Show></td>
                    <td class="num">{num(d.replicas.length)}</td>
                    <td class="num">{bytes(d.size)}</td>
                    <td class="num">{bytes(d.usableBytes)}</td>
                    <td class="num">{bytes(d.totalBytes)}</td>
                  </tr>
                  <Show when={open() === id(d)}>
                    <tr class="detail">
                      <td colspan="6">
                        <table>
                          <thead><tr><th>Topic</th><th class="num">Partition</th><th class="num">Size</th><th class="num">Offset lag</th></tr></thead>
                          <tbody>
                            <For each={[...d.replicas].sort((a, b) => b.size - a.size)}>
                              {(r) => (
                                <tr>
                                  <td><a href={`/c/${enc(props.c)}/topics/${enc(r.topic)}`}>{r.topic}</a> <Show when={r.future}><Mark status="running">moving in</Mark></Show></td>
                                  <td class="num">{r.partition}</td>
                                  <td class="num">{bytes(r.size)}</td>
                                  <td class="num">{num(r.offsetLag)}</td>
                                </tr>
                              )}
                            </For>
                          </tbody>
                        </table>
                      </td>
                    </tr>
                  </Show>
                </>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Load>
  );
}

function Reassign(props: { path: string; onClose: () => void; onDone: () => void }) {
  const [topic, setTopic] = createSignal('');
  const [partition, setPartition] = createSignal('0');
  const [replicas, setReplicas] = createSignal('');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    const ids = replicas().split(',').filter((s) => s.trim()).map(Number);
    if (await task.run(() => post(props.path, { topic: topic().trim(), partition: Number(partition()), replicas: ids }))) props.onDone();
  };
  return (
    <Drawer title="Reassign partition" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="Topic"><input type="text" class="mono" required autofocus value={topic()} onInput={(e) => setTopic(e.currentTarget.value)} /></Field>
        <Field label="Partition"><input type="number" min="0" required value={partition()} onInput={(e) => setPartition(e.currentTarget.value)} /></Field>
        <Field label="Replicas" hint="Broker IDs, comma-separated; the first is the preferred leader">
          <input type="text" class="mono" required placeholder="1,2,3" value={replicas()} onInput={(e) => setReplicas(e.currentTarget.value)} />
        </Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Reassign</button></div>
      </form>
    </Drawer>
  );
}

function Reassignments(props: { c: string }) {
  const path = () => `/clusters/${enc(props.c)}/reassignments`;
  const [version, reload] = useReload();
  const list = createMemo(() => (version(), get<Reassignment[]>(path())));
  const [adding, setAdding] = createSignal(false);
  const task = useTask();
  const cancel = (r: Reassignment) => task.run(() => post(path(), { topic: r.topic, partition: r.partition, replicas: null }).then(reload));
  return (
    <>
      <div class="row">
        <button onClick={() => setAdding(true)}>Reassign partition</button>
        <button onClick={reload}>Refresh</button>
      </div>
      <Show when={adding()}><Reassign path={path()} onClose={() => setAdding(false)} onDone={() => (setAdding(false), reload())} /></Show>
      <Notice error={task.error()} />
      <Load>
        <Show when={list().length} fallback={<Empty>No reassignment in progress.</Empty>}>
          <table>
            <thead><tr><th>Topic</th><th class="num">Partition</th><th>Replicas</th><th>Adding</th><th>Removing</th><th /></tr></thead>
            <tbody>
              <For each={list()}>
                {(r) => (
                  <tr>
                    <td>{r.topic}</td>
                    <td class="num">{r.partition}</td>
                    <td class="mono">{r.replicas.join(', ')}</td>
                    <td class="mono">{r.adding.join(', ') || '–'}</td>
                    <td class="mono">{r.removing.join(', ') || '–'}</td>
                    <td><button disabled={task.busy()} onClick={() => cancel(r)}>Cancel</button></td>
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

/** `/brokers`, `/brokers/~logdirs`, `/brokers/~reassignments` */
export function Brokers() {
  const params = useParams();
  return (
    <Page crumbs={params.c} title="Brokers">
      <Tabs base={`/c/${enc(params.c!)}/brokers`} items={[['', 'Brokers'], ['~logdirs', 'Log dirs'], ['~reassignments', 'Reassignments']]} />
      <Show when={!params.tab}><List c={params.c!} /></Show>
      <Show when={params.tab === '~logdirs'}><LogDirs c={params.c!} /></Show>
      <Show when={params.tab === '~reassignments'}><Reassignments c={params.c!} /></Show>
    </Page>
  );
}

export function Broker() {
  const params = useParams();
  const base = () => `/c/${enc(params.c!)}/brokers`;
  const known = createMemo(() =>
    get<Overview>('/clusters/' + enc(params.c!)).then((o) => {
      if (!o.brokers.some((b) => String(b.id) === params.id)) throw new Error(`Broker ${params.id} is not in the cluster.`);
      return true;
    }),
  );
  return (
    <Found crumbs={<a href={base()}>Brokers</a>} title={'Broker ' + params.id} ready={known}>
    <Page crumbs={<a href={base()}>Brokers</a>} title={'Broker ' + params.id}>
      <Tabs base={base() + '/' + params.id} items={[['', 'Config'], ['logdirs', 'Log dirs']]} />
      <Show when={params.tab === 'logdirs'} fallback={<ConfigTable path={`/clusters/${enc(params.c!)}/brokers/${params.id}/config`} />}>
        <LogDirs c={params.c!} broker={Number(params.id)} />
      </Show>
    </Page>
    </Found>
  );
}
