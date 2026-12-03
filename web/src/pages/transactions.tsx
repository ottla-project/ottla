import { useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get } from '../api';
import type { Transaction, TransactionDetail } from '../api.gen';
import { Empty, Load, Mark, num, Page, Stat, type Status, time } from '../ui';

const STATE: Record<string, Status> = {
  Ongoing: 'running', PrepareCommit: 'running', PrepareAbort: 'warning', PrepareEpochFence: 'warning',
  CompleteCommit: 'success', CompleteAbort: 'neutral', Empty: 'neutral', Dead: 'neutral',
};
const State = (props: { state: string }) => <Mark status={STATE[props.state] ?? 'neutral'}>{props.state}</Mark>;

export function Transactions() {
  const params = useParams();
  const list = createMemo(() => get<Transaction[]>(`/clusters/${enc(params.c!)}/transactions`));
  const [q, setQ] = createSignal('');
  const [open, setOpen] = createSignal(false);
  const shown = () => list().filter((t) => t.id.includes(q().trim()) && (!open() || t.state === 'Ongoing' || t.state.startsWith('Prepare')));
  return (
    <Page crumbs={params.c} title="Transactions">
      <Load>
        <Show when={list().length} fallback={<Empty>No transactional ids. They appear when a transactional producer starts.</Empty>}>
          <div class="row">
            <input type="search" aria-label="Filter by transactional id" placeholder="Transactional id" style={{ width: '320px' }} value={q()} onInput={(e) => setQ(e.currentTarget.value)} />
            <label class="check"><input type="checkbox" checked={open()} onChange={(e) => setOpen(e.currentTarget.checked)} />Open only</label>
            <span class="meta">{num(shown().length)} of {num(list().length)}</span>
          </div>
          <table>
            <thead><tr><th>Transactional id</th><th>State</th><th class="num">Producer id</th><th class="num">Coordinator</th></tr></thead>
            <tbody>
              <For each={shown()}>
                {(t) => (
                  <tr>
                    <td class="mono"><a href={`/c/${enc(params.c!)}/transactions/${enc(t.id)}`}>{t.id}</a></td>
                    <td><State state={t.state} /></td>
                    <td class="num">{t.producerId}</td>
                    <td class="num"><a href={`/c/${enc(params.c!)}/brokers/${t.coordinator}`}>{t.coordinator}</a></td>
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

export function TransactionPage() {
  const params = useParams();
  const base = () => `/c/${enc(params.c!)}`;
  const t = createMemo(() => get<TransactionDetail>(`/clusters/${enc(params.c!)}/transactions/${enc(params.id!)}`));
  return (
    <Page crumbs={<a href={base() + '/transactions'}>Transactions</a>} title={params.id}>
      <Load>
        <div class="stats">
          <Stat label="State" value={<State state={t().state} />} />
          <Stat label="Producer id" value={t().producerId} />
          <Stat label="Producer epoch" value={t().producerEpoch} />
          <Stat label="Timeout" value={t().timeoutMs / 1000 + ' s'} />
          <Stat label="Started" value={t().started == null ? '–' : time(t().started!)} />
        </div>
        <h2>Partitions</h2>
        <Show when={t().partitions.length} fallback={<Empty>No partitions: no transaction is open.</Empty>}>
          <table>
            <thead><tr><th>Topic</th><th class="num">Partition</th></tr></thead>
            <tbody>
              <For each={t().partitions}>
                {(p) => <tr><td><a href={`${base()}/topics/${enc(p.topic)}`}>{p.topic}</a></td><td class="num">{p.partition}</td></tr>}
              </For>
            </tbody>
          </table>
        </Show>
      </Load>
    </Page>
  );
}
