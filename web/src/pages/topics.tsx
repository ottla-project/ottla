import { useLocation, useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get, type Page as Paged, type TopicSummary } from '../api';
import { Empty, Load, Mark, num, Page } from '../ui';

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
  const topics = createMemo(() =>
    get<Paged<TopicSummary>>(`/clusters/${enc(params.c!)}/topics`, { q: sp().get('q') ?? '', page: page(), internal: internal(), size: SIZE }),
  );

  const [draft, setDraft] = createSignal(() => sp().get('q') ?? '');
  let timer: ReturnType<typeof setTimeout> | undefined;
  const search = (q: string) => {
    setDraft(q);
    clearTimeout(timer);
    timer = setTimeout(() => setSp({ q: q || undefined, page: undefined }), 200);
  };

  return (
    <Page crumbs={params.c} title="Topics">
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
