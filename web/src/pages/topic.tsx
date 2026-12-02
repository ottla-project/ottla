import { useParams } from '@solidjs/router';
import { affects, createMemo, createSignal, For, isPending, refresh, Show } from 'solid-js';
import { enc, get, type Message, type Topic as Data } from '../api';
import { Empty, Load, Mark, num, Page, Stat, Tabs, time } from '../ui';

function pretty(s: string | null) {
  if (s == null) return 'null';
  try {
    return JSON.stringify(JSON.parse(s), null, 2);
  } catch {
    return s;
  }
}

function Partitions(props: { t: Data }) {
  const sum = (f: (x: Data['partitions'][number]) => number) => props.t.partitions.reduce((a, x) => a + f(x), 0);
  return (
    <>
      <div class="stats">
        <Stat label="Partitions" value={num(props.t.partitions.length)} />
        <Stat label="Replication" value={props.t.partitions[0]?.replicas.length ?? 0} />
        <Stat label="Out of sync" value={num(sum((x) => x.replicas.length - x.isr.length))} />
        <Stat label="Messages" value={num(sum((x) => (x.endOffset ?? 0) - (x.startOffset ?? 0)))} />
      </div>
      <table>
        <thead>
          <tr><th class="num">Partition</th><th class="num">Leader</th><th>Replicas</th><th>ISR</th><th class="num">Start offset</th><th class="num">End offset</th><th class="num">Messages</th></tr>
        </thead>
        <tbody>
          <For each={props.t.partitions}>
            {(x) => (
              <tr>
                <td class="num">{x.id}</td>
                <td class="num">{x.leader ?? <Mark status="danger">Offline</Mark>}</td>
                <td class="mono">{x.replicas.join(', ')}</td>
                <td class="mono">{x.isr.join(', ')}</td>
                <td class="num">{num(x.startOffset)}</td>
                <td class="num">{num(x.endOffset)}</td>
                <td class="num">{x.endOffset != null && x.startOffset != null ? num(x.endOffset - x.startOffset) : '–'}</td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </>
  );
}

function Messages(props: { c: string; t: Data }) {
  const [partition, setPartition] = createSignal('');
  const [limit, setLimit] = createSignal(50);
  const [open, setOpen] = createSignal<string>();
  const msgs = createMemo(() =>
    get<Message[]>(`/clusters/${enc(props.c)}/topics/${enc(props.t.name)}/messages`, { partition: partition(), limit: limit() }),
  );
  const id = (m: Message) => m.partition + ':' + m.offset;
  const reload = () => {
    affects(msgs);
    refresh(msgs);
  };

  return (
    <>
      <div class="row">
        <select aria-label="Partition" value={partition()} onChange={(e) => setPartition(e.currentTarget.value)}>
          <option value="">All partitions</option>
          <For each={props.t.partitions}>{(x) => <option value={String(x.id)}>Partition {x.id}</option>}</For>
        </select>
        <select aria-label="Messages per partition" value={String(limit())} onChange={(e) => setLimit(Number(e.currentTarget.value))}>
          <For each={[20, 50, 100, 500]}>{(n) => <option value={String(n)}>Newest {n} per partition</option>}</For>
        </select>
        <button class="primary" onClick={reload}>Refresh</button>
      </div>
      <Load>
        <div class="meta" style={{ 'margin-bottom': '8px' }}>{isPending(() => msgs()) ? 'Loading…' : num(msgs().length) + ' messages'}</div>
        <Show when={msgs().length} fallback={<Empty>No messages. The selected partitions are empty.</Empty>}>
          <table>
            <thead>
              <tr><th class="num">Partition</th><th class="num">Offset</th><th>Timestamp</th><th style={{ width: '18%' }}>Key</th><th style={{ width: '48%' }}>Value</th></tr>
            </thead>
            <tbody>
              <For each={msgs()}>
                {(m) => (
                  <>
                    <tr class={['clickable', { open: open() === id(m) }]} onClick={() => setOpen(open() === id(m) ? undefined : id(m))}>
                      <td class="num">{m.partition}</td>
                      <td class="num">{num(m.offset)}</td>
                      <td class="mono" style={{ 'white-space': 'nowrap' }}>{time(m.timestamp)}</td>
                      <td class="mono clip">{m.key ?? <span class="meta">null</span>}</td>
                      <td class="mono clip">{m.value ?? <span class="meta">null</span>}</td>
                    </tr>
                    <Show when={open() === id(m)}>
                      <tr class="detail">
                        <td colspan="5">
                          <div class="meta">Value · {num(m.valueSize)} B</div>
                          <pre>{pretty(m.value)}</pre>
                          <div class="meta">Key · {num(m.keySize)} B</div>
                          <pre>{pretty(m.key)}</pre>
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
    </>
  );
}

export function Topic() {
  const params = useParams();
  const base = () => `/c/${enc(params.c!)}/topics`;
  const topic = createMemo(() => get<Data>(`/clusters/${enc(params.c!)}/topics/${enc(params.name!)}`));
  return (
    <Page crumbs={<a href={base()}>Topics</a>} title={params.name}>
      <Tabs base={base() + '/' + enc(params.name!)} items={[['', 'Overview'], ['messages', 'Messages']]} />
      <Load>
        <Show when={params.tab === 'messages'} fallback={<Partitions t={topic()} />}>
          <Messages c={params.c!} t={topic()} />
        </Show>
      </Load>
    </Page>
  );
}
