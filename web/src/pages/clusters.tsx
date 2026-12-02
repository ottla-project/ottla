import { createMemo, Errored, For, Loading, Show } from 'solid-js';
import { type ClusterRef, enc, get, type Overview } from '../api';
import { Empty, Load, Mark, num, Page } from '../ui';

function Card(props: { c: ClusterRef }) {
  // Each card connects on its own, so one slow cluster does not block the rest.
  const o = createMemo(() => get<Overview>('/clusters/' + enc(props.c.name)));
  return (
    <a class="card" href={'/c/' + enc(props.c.name)}>
      <b>{props.c.name}</b>
      <div class="meta">{props.c.bootstrap}</div>
      <Errored fallback={() => <Mark status="danger">Offline</Mark>}>
        <Loading fallback={<Mark status="neutral">Connecting</Mark>}>
          <Mark status="success">Online</Mark>
          <div>Brokers {num(o().brokers.length)} · Topics {num(o().topics)} · Groups {num(o().groups)}</div>
        </Loading>
      </Errored>
    </a>
  );
}

export function Clusters() {
  const clusters = createMemo(() => get<ClusterRef[]>('/clusters'));
  return (
    <Page title="Clusters">
      <Load>
        <Show when={clusters().length} fallback={<Empty>No clusters. Add one under [[clusters]] in ottla.toml.</Empty>}>
          <div class="cards"><For each={clusters()}>{(c) => <Card c={c} />}</For></div>
        </Show>
      </Load>
    </Page>
  );
}
