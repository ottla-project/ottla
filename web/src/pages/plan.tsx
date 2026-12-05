import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get, type Overview, type PlannedMove, post, put } from '../api';
import { Drawer, Empty, Field, Load, Notice, num, useTask } from '../ui';

/**
 * Proposes where partitions should be, shows what would move, and starts the moves.
 * With `topic` it only changes that topic's replication factor.
 */
export function PlanDrawer(props: { c: string; topic?: string; factor?: number; onClose: () => void; onDone: () => void }) {
  const brokers = createMemo(() => get<Overview>('/clusters/' + enc(props.c)).then((o) => o.brokers.map((b) => b.id)));
  const [topics, setTopics] = createSignal('');
  const [out, setOut] = createSignal<number[]>([]);
  const [factor, setFactor] = createSignal(props.factor ? String(props.factor) : '');
  const [rebalance, setRebalance] = createSignal(!props.topic);
  const [moves, setMoves] = createSignal<PlannedMove[]>();
  const task = useTask();
  const changed = () => (moves() ?? []).filter((m) => m.current.join() !== m.replicas.join());
  /** An edit makes the shown proposal stale. */
  const edit = <T,>(set: (v: T) => unknown) => (v: T) => (setMoves(undefined), set(v));
  const propose = (e: Event) => {
    e.preventDefault();
    return task.run(async () => {
      const names = props.topic ? [props.topic] : topics().split(/[\s,]+/).filter(Boolean);
      if (!names.length) throw new Error('Name at least one topic.');
      const body = { topics: names, brokers: brokers().filter((b) => !out().includes(b)), replicationFactor: factor() ? Number(factor()) : undefined, rebalance: rebalance() };
      setMoves(await post<PlannedMove[]>(`/clusters/${enc(props.c)}/reassignment-plan`, body));
    });
  };
  const apply = async () => {
    const body = changed().map(({ topic, partition, replicas }) => ({ topic, partition, replicas }));
    if (await task.run(() => put(`/clusters/${enc(props.c)}/reassignments`, body))) props.onDone();
  };
  return (
    <Drawer title={props.topic ? 'Change replication factor' : 'Plan reassignment'} onClose={props.onClose}>
      <form onSubmit={propose}>
        <Show when={!props.topic}>
          <Field label="Topics" hint="Names separated by spaces or new lines">
            <textarea rows="4" class="mono" required autofocus value={topics()} onInput={(e) => edit(setTopics)(e.currentTarget.value)} />
          </Field>
          <Load>
            <Field label="Brokers that may hold replicas">
              <div class="row" style={{ margin: 0 }}>
                <For each={brokers()}>
                  {(b) => (
                    <label class="check">
                      <input type="checkbox" checked={!out().includes(b)} onChange={(e) => edit(setOut)(e.currentTarget.checked ? out().filter((x) => x !== b) : [...out(), b])} />
                      {b}
                    </label>
                  )}
                </For>
              </div>
            </Field>
          </Load>
        </Show>
        <Field label="Replication factor" hint={props.topic ? `Currently ${props.factor}` : 'Empty keeps each partition\'s current count'}>
          <input type="number" min="1" required={!!props.topic} value={factor()} onInput={(e) => edit(setFactor)(e.currentTarget.value)} />
        </Field>
        <Show when={!props.topic}>
          <label class="check"><input type="checkbox" checked={rebalance()} onChange={(e) => edit(setRebalance)(e.currentTarget.checked)} />Even out replicas and preferred leaders</label>
        </Show>
        <Notice error={task.error()} />
        <Show when={moves()}>
          <Show when={changed().length} fallback={<Empty>Nothing would move.</Empty>}>
            <div class="meta">{num(changed().length)} of {num(moves()!.length)} partitions change. The first replica is the preferred leader.</div>
            <table>
              <thead><tr><th>Topic</th><th class="num">Partition</th><th>Now</th><th>Proposed</th></tr></thead>
              <tbody>
                <For each={changed()}>
                  {(m) => <tr><td>{m.topic}</td><td class="num">{m.partition}</td><td class="mono">{m.current.join(', ')}</td><td class="mono">{m.replicas.join(', ')}</td></tr>}
                </For>
              </tbody>
            </table>
          </Show>
        </Show>
        <div class="row end">
          <button type="submit" disabled={task.busy()}>Preview</button>
          <button type="button" class="primary" disabled={task.busy() || !changed().length} onClick={apply}>Start {num(changed().length)} moves</button>
        </div>
      </form>
    </Drawer>
  );
}
