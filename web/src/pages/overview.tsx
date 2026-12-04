import { useParams } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { enc, get, type Overview as Data } from '../api';
import { LineChart, rate } from '../chart';
import { Load, Mark, num, Page, Stat } from '../ui';

type Sample = { ts: number; endOffsets: number; lag: number };

/** Sampled by the server; the produce rate is the growth of the end offsets between samples. */
function Graphs(props: { c: string }) {
  const h = createMemo(() => get<{ intervalSecs: number; samples: Sample[] }>(`/clusters/${enc(props.c)}/history`));
  return (
    <Load>
      <Show when={h().intervalSecs}>
        <div class="charts">
          <LineChart title="Messages in per second" unit="/s" points={rate(h().samples.map((s) => ({ ts: s.ts, v: s.endOffsets })))} />
          <LineChart title="Total consumer lag" points={h().samples.map((s) => ({ ts: s.ts, v: s.lag }))} />
        </div>
      </Show>
    </Load>
  );
}

function BrokerTable(props: { c: string; o: Data }) {
  return (
    <table>
      <thead><tr><th class="num">ID</th><th>Host</th><th>Rack</th><th>Role</th></tr></thead>
      <tbody>
        <For each={props.o.brokers}>
          {(b) => (
            <tr>
              <td class="num"><a href={`/c/${enc(props.c)}/brokers/${b.id}`}>{b.id}</a></td>
              <td class="mono">{b.host}:{b.port}</td>
              <td>{b.rack ?? '–'}</td>
              <td>{b.id === props.o.controllerId ? <Mark>controller</Mark> : ''}</td>
            </tr>
          )}
        </For>
      </tbody>
    </table>
  );
}

export function Overview() {
  const params = useParams();
  const o = createMemo(() => get<Data>('/clusters/' + enc(params.c!)));
  return (
    <Page crumbs={params.c} title="Overview">
      <Load>
        <div class="stats">
          <Stat label="Brokers" value={num(o().brokers.length)} />
          <Stat label="Controller" value={o().controllerId} />
          <Stat label="Topics" value={num(o().topics)} />
          <Stat label="Consumer groups" value={num(o().groups)} />
        </div>
        <div class="meta">Cluster ID {o().clusterId}</div>
        <Graphs c={params.c!} />
        <h2>Brokers</h2>
        <BrokerTable c={params.c!} o={o()} />
      </Load>
    </Page>
  );
}
