import { useNavigate, useParams } from '@solidjs/router';
import { createEffect, createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';
import type { CatalogEntry } from '../api.gen';
import { type ConfigEntry, del, enc, get, type Page as Paged, post, type Topic, type TopicSummary } from '../api';
import { BY_OFFSET } from './topic';
import { bytes, Confirm, Drawer, Empty, Field, Load, Mark, Notice, num, Page, Pager, saveCsv, unitHint, useReload, useSearch, useTask } from '../ui';

/** What a new topic starts from when it copies another. */
type Init = { from: string; partitions: number; rf: number; configs: Record<string, string> };
const POLICIES = ['delete', 'compact', 'compact,delete'];

function Create(props: { c: string; init?: Init; onClose: () => void; onDone: (name: string) => void }) {
  const { 'cleanup.policy': policy0 = '', 'retention.ms': retention0 = '', ...rest } = props.init?.configs ?? {};
  const [name, setName] = createSignal('');
  const [partitions, setPartitions] = createSignal(String(props.init?.partitions ?? 1));
  const [rf, setRf] = createSignal(String(props.init?.rf ?? 1));
  const [policy, setPolicy] = createSignal(POLICIES.includes(policy0) ? policy0 : '');
  const [retention, setRetention] = createSignal(retention0);
  const [extra, setExtra] = createSignal(Object.entries(POLICIES.includes(policy0) || !policy0 ? rest : { ...rest, 'cleanup.policy': policy0 }).map(([k, v]) => k + '=' + v).join('\n'));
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
        <Show when={props.init}>{(i) => <div class="notice">Starts from the settings of <span class="mono">{i().from}</span>. Records are not copied.</div>}</Show>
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
        <Field label="Retention (ms)" hint={unitHint('retention.ms', retention()) ?? 'Empty for the broker default; -1 keeps records forever'}><input type="number" min="-1" value={retention()} onInput={(e) => setRetention(e.currentTarget.value)} /></Field>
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
  const nav = useNavigate();
  const [sp, setSp] = useSearch();
  const page = () => Number(sp().get('page') ?? 0);
  const internal = () => sp().get('internal') === '1';
  const [version, reload] = useReload();
  const [creating, setCreating] = createSignal<Init | true>();
  // `?clone=<topic>` opens the form filled from that topic.
  createEffect(() => sp().get('clone'), (from) => {
    if (!from) return;
    const path = `/clusters/${enc(params.c!)}/topics/${enc(from)}`;
    Promise.all([get<Topic>(path), get<ConfigEntry[]>(path + '/config')]).then(([t, cfg]) => {
      const configs = Object.fromEntries(cfg.filter((e) => e.source === 'topic' && e.value != null).map((e) => [e.name, e.value!]));
      setCreating({ from, partitions: t.partitions.length, rf: t.partitions[0]?.replicas.length ?? 1, configs });
    }, () => {});
    setSp({ clone: undefined });
  });
  const sizes = createMemo(() => get<Record<string, number>>(`/clusters/${enc(params.c!)}/topic-sizes`));
  const [marked, setPicked] = createSignal<string[]>([]);
  // Only what the list shows counts: a topic that a new search or page hid is no longer picked.
  const picked = () => marked().filter((n) => topics().items.some((x) => x.name === n));
  const [bulk, setBulk] = createSignal<'Delete' | 'Purge'>();
  const exporting = useTask();
  /** Runs on every picked topic and reports the ones that failed. */
  const each = async (f: (path: string) => Promise<unknown>) => {
    const failed: string[] = [];
    for (const n of picked()) await f(`/clusters/${enc(params.c!)}/topics/${enc(n)}`).catch((e) => failed.push(n + ': ' + e.message));
    setPicked([]);
    reload();
    if (failed.length) throw new Error(failed.join(' · '));
  };
  const exportCsv = () =>
    exporting.run(async () => {
      const rows: TopicSummary[] = [];
      for (let p = 0, total = 1; rows.length < total; p++) {
        const r = await get<Paged<TopicSummary>>(`/clusters/${enc(params.c!)}/topics`, { q: sp().get('q') ?? '', page: p, internal: internal(), size: 500 });
        if (!r.items.length) break;
        rows.push(...r.items);
        total = r.total;
      }
      const size = await get<Record<string, number>>(`/clusters/${enc(params.c!)}/topic-sizes`).catch(() => ({}) as Record<string, number>);
      const head = ['name', 'partitions', 'replication_factor', 'out_of_sync_replicas', 'offline_partitions', 'messages', 'size_bytes'];
      saveCsv('topics-' + params.c, head, rows.map((t) => [t.name, t.partitions, t.replicationFactor, t.outOfSyncReplicas, t.offlinePartitions, t.messages, size[t.name]]));
    });
  const topics = createMemo(() =>
    (version(), get<Paged<TopicSummary>>(`/clusters/${enc(params.c!)}/topics`, { q: sp().get('q') ?? '', page: page(), internal: internal(), size: SIZE, ...(sp().get('label') ? { label: sp().get('label')! } : {}) })),
  );
  // The catalog's entries are globs; the first that matches a topic describes it.
  const catalog = createMemo(() => get<CatalogEntry[]>(`/clusters/${enc(params.c!)}/catalog`).catch((): CatalogEntry[] => []));
  const described = (name: string) => catalog().find((e) => new RegExp('^' + e.topics.split('*').map((s) => s.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*') + '$').test(name));
  const labels = () => [...new Set(catalog().flatMap((e) => e.labels))].sort();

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
        {(init) => <Create c={params.c!} init={init() === true ? undefined : (init() as Init)} onClose={() => setCreating(undefined)} onDone={(name) => (setCreating(undefined), reload(), nav(`/c/${enc(params.c!)}/topics/${enc(name)}`))} />}
      </Show>
      <Show when={bulk()}>
        {(what) => (
          <Confirm title={`${what()} ${picked().length} topics`} expect={`${picked().length} topics`} action={what()} onClose={() => setBulk(undefined)} onConfirm={() => each((path) => del(what() === 'Delete' ? path : path + '/messages'))}>
            <div>{what() === 'Delete' ? 'Deletes these topics and all of their records. This cannot be undone.' : 'Deletes every record of these topics. Offsets keep counting from where they were.'}</div>
            <div class="mono">{picked().join(', ')}</div>
          </Confirm>
        )}
      </Show>
      <div class="row">
        <input type="search" placeholder="Search name" aria-label="Search name" style={{ width: '260px' }} value={draft()} onInput={(e) => search(e.currentTarget.value)} />
        <label class="check">
          <input type="checkbox" checked={internal()} onChange={(e) => setSp({ internal: e.currentTarget.checked ? '1' : undefined, page: undefined })} />
          Show internal
        </label>
        <Loading>
          <Show when={labels().length}>
            <select aria-label="Label" value={sp().get('label') ?? ''} onChange={(e) => setSp({ label: e.currentTarget.value || undefined, page: undefined })}>
              <option value="">All labels</option>
              <For each={labels()}>{(l) => <option value={l}>{l}</option>}</For>
            </select>
          </Show>
        </Loading>
        <span class="grow" />
        <Show when={picked().length}>
          <span class="meta">{picked().length} selected</span>
          <button onClick={() => setBulk('Purge')}>Purge</button>
          <button onClick={() => setBulk('Delete')}>Delete</button>
          <button onClick={() => setPicked([])}>Clear</button>
        </Show>
        <button disabled={exporting.busy()} onClick={exportCsv}>Export CSV</button>
      </div>
      <Notice error={exporting.error()} />
      <Load>
        <Show when={topics().items.length} fallback={<Empty>No topics match.</Empty>}>
          <table>
            <thead>
              <tr>
                <th style={{ width: '1%' }}>
                  <input type="checkbox" aria-label="Select all on this page" checked={topics().items.every((x) => picked().includes(x.name))} onChange={(e) => setPicked(e.currentTarget.checked ? topics().items.map((x) => x.name) : [])} />
                </th>
                <th>Name</th><th class="num">Partitions</th><th class="num">Replication</th><th class="num">Out of sync</th><th class="num" title={BY_OFFSET}>Messages</th>
                <th class="num" title="On disk, over every replica">Size</th>
              </tr>
            </thead>
            <tbody>
              <For each={topics().items}>
                {(x) => (
                  <tr>
                    <td><input type="checkbox" aria-label={'Select ' + x.name} checked={picked().includes(x.name)} onChange={(e) => setPicked(e.currentTarget.checked ? [...picked(), x.name] : picked().filter((n) => n !== x.name))} /></td>
                    <td>
                      <a href={`/c/${enc(params.c!)}/topics/${enc(x.name)}`}>{x.name}</a>{' '}
                      <Show when={x.internal}><Mark status="neutral">internal</Mark></Show>{' '}
                      <Show when={x.offlinePartitions}><Mark status="danger">{x.offlinePartitions} offline</Mark></Show>
                      <Loading>
                        <Show when={described(x.name)}>
                          {(e) => <span title={e().description ?? undefined}><For each={e().labels}>{(l) => <><Mark status="neutral">{l}</Mark>{' '}</>}</For><Show when={e().owner}><span class="meta">{e().owner}</span></Show></span>}
                        </Show>
                      </Loading>
                    </td>
                    <td class="num">{num(x.partitions)}</td>
                    <td class="num">{x.replicationFactor}</td>
                    <td class="num">{x.outOfSyncReplicas ? <Mark status="warning">{x.outOfSyncReplicas}</Mark> : 0}</td>
                    <td class="num">{num(x.messages)}</td>
                    <td class="num"><Errored fallback={() => '–'}><Loading fallback="…">{bytes(sizes()[x.name])}</Loading></Errored></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <Pager page={page()} size={SIZE} shown={topics().items.length} total={topics().total} onPage={(p) => setSp({ page: p ? String(p) : undefined })} />
        </Show>
      </Load>
    </Page>
  );
}
