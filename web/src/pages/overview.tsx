import { useParams } from '@solidjs/router';
import { createMemo, For } from 'solid-js';
import { enc, get, type Overview as Data } from '../api';
import { Load, Mark, num, Page, Stat } from '../ui';

function BrokerTable(props: { o: Data }) {
  return (
    <table>
      <thead><tr><th class="num">ID</th><th>Host</th><th>Rack</th><th>Role</th></tr></thead>
      <tbody>
        <For each={props.o.brokers}>
          {(b) => (
            <tr>
              <td class="num">{b.id}</td>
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
        <h2>Brokers</h2>
        <BrokerTable o={o()} />
      </Load>
    </Page>
  );
}

export function Brokers() {
  const params = useParams();
  const o = createMemo(() => get<Data>('/clusters/' + enc(params.c!)));
  return (
    <Page crumbs={params.c} title="Brokers">
      <Load><BrokerTable o={o()} /></Load>
    </Page>
  );
}
