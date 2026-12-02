import { useLocation, useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get, type Page as Paged, post, type TopicSummary } from '../api';
import { Drawer, Empty, Field, Load, Mark, Notice, num, Page, useReload, useTask } from '../ui';

function Create(props: { c: string; onClose: () => void; onDone: (name: string) => void }) {
  const [name, setName] = createSignal('');
  const [partitions, setPartitions] = createSignal('1');
  const [rf, setRf] = createSignal('1');
  const [policy, setPolicy] = createSignal('');
  const [retention, setRetention] = createSignal('');
  const [extra, setExtra] = createSignal('');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    const ok = await task.run(() => {
      const configs: Record<string, string> = {};
      if (policy()) configs['cleanup.policy'] = policy();
      if (retention()) configs['retention.ms'] = retention();
      for (const line of extra().split('\n').filter((l) => l.trim())) {
        const i = line.indexOf('=');
        if (i < 1) throw new Error(`Config line needs "name=value": ${line}`);
        configs[line.slice(0, i).trim()] = line.slice(i + 1).trim();
      }
      return post(`/clusters/${enc(props.c)}/topics`, { name: name().trim(), partitions: Number(partitions()), replicationFactor: Number(rf()), configs });
    });
    if (ok) props.onDone(name().trim());
  };
  return (
    <Drawer title="Create topic" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="Name"><input type="text" class="mono" required autofocus value={name()} onInput={(e) => setName(e.currentTarget.value)} /></Field>
        <Field label="Partitions"><input type="number" min="1" required value={partitions()} onInput={(e) => setPartitions(e.currentTarget.value)} /></Field>
        <Field label="Replication factor"><input type="number" min="1" required value={rf()} onInput={(e) => setRf(e.currentTarget.value)} /></Field>
        <Field label="Cleanup policy">
          <select value={policy()} onChange={(e) => setPolicy(e.currentTarget.value)}>
            <option value="">Broker default</option>
            <option value="delete">delete</option>
            <option value="compact">compact</option>
            <option value="compact,delete">compact,delete</option>
          </select>
        </Field>
        <Field label="Retention (ms)" hint="Empty for the broker default; -1 keeps records forever"><input type="number" min="-1" value={retention()} onInput={(e) => setRetention(e.currentTarget.value)} /></Field>
        <Field label="Other configs" hint="One per line: name=value"><textarea rows="4" value={extra()} onInput={(e) => setExtra(e.currentTarget.value)} /></Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Create</button></div>
      </form>
    </Drawer>
  );
}

const SIZE = 50;

export function Topics() {
  const params = useParams();
  const loc = useLocation();
  const nav = useNavigate();
  // List state lives in the URL so a filtered view can be shared.
  const sp = createMemo(() => new URLSearchParams(loc.search));
  const page = () => Number(sp().get('page') ?? 0);
  const internal = () => sp().get('internal') === '1';
  const setSp = (patch: Record<string, string | undefined>) => {
    const next = new URLSearchParams(loc.search);
    for (const [k, v] of Object.entries(patch)) v === undefined ? next.delete(k) : next.set(k, v);
    nav(loc.pathname + (next.size ? '?' + next : ''), { replace: true, scroll: false });
  };
  const [version, reload] = useReload();
  const [creating, setCreating] = createSignal(false);
  const topics = createMemo(() =>
    (version(), get<Paged<TopicSummary>>(`/clusters/${enc(params.c!)}/topics`, { q: sp().get('q') ?? '', page: page(), internal: internal(), size: SIZE })),
  );

  const [draft, setDraft] = createSignal(() => sp().get('q') ?? '');
  let timer: ReturnType<typeof setTimeout> | undefined;
  const search = (q: string) => {
    setDraft(q);
    clearTimeout(timer);
    timer = setTimeout(() => setSp({ q: q || undefined, page: undefined }), 200);
  };

  return (
    <Page crumbs={params.c} title="Topics" actions={<button class="primary" onClick={() => setCreating(true)}>Create topic</button>}>
      <Show when={creating()}>
        <Create c={params.c!} onClose={() => setCreating(false)} onDone={(name) => (setCreating(false), reload(), nav(`/c/${enc(params.c!)}/topics/${enc(name)}`))} />
      </Show>
      <div class="row">
        <input type="search" placeholder="Search name" aria-label="Search name" style={{ width: '260px' }} value={draft()} onInput={(e) => search(e.currentTarget.value)} />
        <label class="check">
          <input type="checkbox" checked={internal()} onChange={(e) => setSp({ internal: e.currentTarget.checked ? '1' : undefined, page: undefined })} />
          Show internal
        </label>
      </div>
      <Load>
        <Show when={topics().items.length} fallback={<Empty>No topics match.</Empty>}>
          <table>
            <thead>
              <tr><th>Name</th><th class="num">Partitions</th><th class="num">Replication</th><th class="num">Out of sync</th><th class="num">Messages</th></tr>
            </thead>
            <tbody>
              <For each={topics().items}>
                {(x) => (
                  <tr>
                    <td>
                      <a href={`/c/${enc(params.c!)}/topics/${enc(x.name)}`}>{x.name}</a>{' '}
                      <Show when={x.internal}><Mark status="neutral">internal</Mark></Show>{' '}
                      <Show when={x.offlinePartitions}><Mark status="danger">{x.offlinePartitions} offline</Mark></Show>
                    </td>
                    <td class="num">{num(x.partitions)}</td>
                    <td class="num">{x.replicationFactor}</td>
                    <td class="num">{x.outOfSyncReplicas ? <Mark status="warning">{x.outOfSyncReplicas}</Mark> : 0}</td>
                    <td class="num">{num(x.messages)}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <div class="row" style={{ 'justify-content': 'flex-end', 'margin-top': '8px' }}>
            <span class="meta">{num(page() * SIZE + 1)}–{num(page() * SIZE + topics().items.length)} / {num(topics().total)}</span>
            <button disabled={page() === 0} onClick={() => setSp({ page: page() > 1 ? String(page() - 1) : undefined })}>Previous</button>
            <button disabled={(page() + 1) * SIZE >= topics().total} onClick={() => setSp({ page: String(page() + 1) })}>Next</button>
          </div>
        </Show>
      </Load>
    </Page>
  );
}
