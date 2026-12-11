import { useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';
import { deleteGroup, deleteOffsets, enc, getGroup, getGroupConfig, getGroupHistory, getGroupLags, type Group, type GroupDetail, listGroups, type MemberTasks, type OffsetReset, patchGroupConfig, resetOffsets, type Topology } from '../api';
import { ConfigTable } from '../config';
import { SeriesChart } from '../chart';
import { ResourceAcls } from './acls';
import { saveCsv, TimeInput, Confirm, Empty, Field, Found, Load, Mark, Notice, num, Page, Pager, Stat, type Status, Tabs, useReload, useSearch, useTask, zone } from '../ui';
const STATE: Record<string, Status> = {
  Stable: 'success', Empty: 'neutral', Dead: 'neutral',
  PreparingRebalance: 'running', CompletingRebalance: 'running', Assigning: 'running', Reconciling: 'running',
};

function State(props: { state: string | null }) {
  return <Mark status={STATE[props.state ?? ''] ?? 'neutral'}>{props.state ?? 'Unknown'}</Mark>;
}

const SIZE = 50;

export function Groups() {
  const params = useParams();
  const [sp, setSp] = useSearch();
  const page = () => Number(sp().get('page') ?? 0);
  const type = (g: Group) => g.groupType ?? 'unknown';
  const state = (g: Group) => g.state ?? 'Unknown';
  const values = (of: (g: Group) => string) => [...new Set(groups().map(of))].sort();
  // The broker returns every group at once, so the filters and pages are cut here.
  const shown = () => {
    const words = (sp().get('q') ?? '').toLowerCase().split(/\s+/).filter(Boolean);
    const pick = (key: string, of: (g: Group) => string) => (g: Group) => !sp().get(key) || of(g) === sp().get(key);
    return groups().filter((g) => words.every((w) => g.id.toLowerCase().includes(w))).filter(pick('type', type)).filter(pick('state', state));
  };
  const select = (key: string, all: string, of: (g: Group) => string) => (
    <select aria-label={all} value={sp().get(key) ?? ''} onChange={(e) => setSp({ [key]: e.currentTarget.value || undefined, page: undefined })}>
      <option value="">{all}</option>
      <For each={values(of)}>{(v) => <option value={v}>{v}</option>}</For>
    </select>
  );
  const groups = createMemo(() => listGroups({ path: { c: params.c! } }));
  // Lag costs a request round per group, so it loads beside the list instead of holding it up.
  const lags = createMemo(() => getGroupLags({ path: { c: params.c! } }));
  return (
    <Page crumbs={params.c} title="Consumer groups">
      <Load>
        <Show when={groups().length} fallback={<Empty>No consumer groups. They appear when a client joins one.</Empty>}>
          <div class="row">
            <input type="search" placeholder="Search name" aria-label="Search name" style={{ width: '260px' }} value={sp().get('q') ?? ''} onInput={(e) => setSp({ q: e.currentTarget.value || undefined, page: undefined })} />
            {select('type', 'All types', type)}
            {select('state', 'All states', state)}
            <span class="grow" />
            <button onClick={() => getGroupLags({ path: { c: params.c! } }).then((l) => saveCsv('groups-' + params.c, ['group', 'type', 'state', 'lag', 'coordinator'], shown().map((g) => [g.id, type(g), state(g), l[g.id]?.lag, g.coordinator])))}>Export CSV</button>
          </div>
          <Show when={shown().length} fallback={<Empty>No groups match.</Empty>}>
          <table>
            <thead><tr><th>Group</th><th>Type</th><th>State</th><th class="num">Lag</th><th class="num">Coordinator</th></tr></thead>
            <tbody>
              <For each={shown().slice(page() * SIZE, (page() + 1) * SIZE)}>
                {(g) => (
                  <tr>
                    <td><a href={`/c/${enc(params.c!)}/groups/${enc(g.id)}`}>{g.id}</a></td>
                    <td><Mark>{type(g)}</Mark></td>
                    <td><State state={g.state} /></td>
                    <td class="num"><Errored fallback={() => '–'}><Loading fallback="…">{num(lags()[g.id]?.lag)}</Loading></Errored></td>
                    <td class="num">{g.coordinator}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <Show when={shown().length > SIZE}>
            <Pager page={page()} size={SIZE} shown={Math.min(SIZE, shown().length - page() * SIZE)} total={shown().length} onPage={(p) => setSp({ page: p ? String(p) : undefined })} />
          </Show>
          </Show>
        </Show>
      </Load>
    </Page>
  );
}

function Offsets(props: { c: string; g: GroupDetail }) {
  const share = () => props.g.groupType === 'share';
  return (
    <Show when={props.g.offsets.length} fallback={<Empty>{share() ? 'No share-partition state. It appears once a member reads a topic.' : 'No committed offsets. They appear after the group commits.'}</Empty>}>
      <table>
        <thead>
          <tr>
            <th>Topic</th><th class="num">Partition</th><th class="num">{share() ? 'Start offset' : 'Committed'}</th>
            <th class="num">End offset</th><th class="num">Lag</th><Show when={!share()}><th>Member</th></Show>
          </tr>
        </thead>
        <tbody>
          <For each={props.g.offsets}>
            {(o) => (
              <tr>
                <td><a href={`/c/${enc(props.c)}/topics/${enc(o.topic)}`}>{o.topic}</a></td>
                <td class="num">{o.partition}</td>
                <td class="num">{num(o.offset)}</td>
                <td class="num">{num(o.endOffset)}</td>
                <td class="num">{num(o.lag)}</td>
                <Show when={!share()}><td class="mono">{o.memberId ?? '–'}</td></Show>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </Show>
  );
}

function tasks(t: MemberTasks, epoch: number) {
  const part = (label: string, ids: string[]) => (ids.length ? [`${label} ${ids.join(' ')}`] : []);
  const notes = [...(t.reconciled ? [] : ['reconciling']), ...(t.topologyEpoch < epoch ? [`topology epoch ${t.topologyEpoch}`] : [])];
  return [...part('active', t.active), ...part('standby', t.standby), ...part('warmup', t.warmup), ...notes].join(' · ') || '–';
}

function TopologyView(props: { c: string; t: Topology }) {
  const topics = (names: string[]) => (
    <td class="mono"><For each={names} fallback="–">{(n) => <div><a href={`/c/${enc(props.c)}/topics/${enc(n)}`}>{n}</a></div>}</For></td>
  );
  return (
    <Show when={props.t.subtopologies.length} fallback={<Empty>The group has no topology yet. It appears when a member joins.</Empty>}>
      <table>
        <thead><tr><th>Subtopology</th><th>Source topics</th><th>Repartition sources</th><th>Repartition sinks</th><th>Changelogs</th></tr></thead>
        <tbody>
          <For each={props.t.subtopologies}>
            {(s) => <tr><td class="mono">{s.id}</td>{topics(s.sourceTopics)}{topics(s.repartitionSourceTopics)}{topics(s.repartitionSinkTopics)}{topics(s.changelogTopics)}</tr>}
          </For>
        </tbody>
      </table>
    </Show>
  );
}

function Members(props: { g: GroupDetail }) {
  return (
    <Show when={props.g.membersKnown} fallback={<Empty>This broker cannot describe the members of {props.g.groupType} groups.</Empty>}>
      <Show when={props.g.members.length} fallback={<Empty>No active members. The group is empty.</Empty>}>
        <div class="row">
          <span class="grow" />
          <button onClick={() => saveCsv('members-' + props.g.id, ['member_id', 'client_id', 'host', 'assignments'], props.g.members.map((m) => [m.memberId, m.clientId, m.host, m.assignments.map((a) => `${a.topic}[${a.partitions.join(' ')}]`).join(' ')]))}>Export CSV</button>
        </div>
        <table>
          <thead><tr><th>Member ID</th><th>Client ID</th><th>Host</th><Show when={props.g.topology}><th>Tasks</th></Show><th>Assigned partitions</th></tr></thead>
          <tbody>
            <For each={props.g.members}>
              {(m) => (
                <tr>
                  <td class="mono">{m.memberId}</td>
                  <td>{m.clientId}</td>
                  <td class="mono">{m.host}</td>
                  <Show when={m.tasks}>{(t) => <td class="mono">{tasks(t(), props.g.topology!.epoch)}</td>}</Show>
                  <td class="mono">{m.assignments.map((a) => `${a.topic}[${a.partitions.join(',')}]`).join(' ') || '–'}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Show>
  );
}

function Reset(props: { c: string; id: string; g: GroupDetail; onDone: () => void }) {
  const topics = () => [...new Set(props.g.offsets.map((o) => o.topic))];
  const [topic, setTopic] = createSignal(topics()[0] ?? '');
  const [partitions, setPartitions] = createSignal('');
  const [to, setTo] = createSignal<OffsetReset['to']>('earliest');
  const [value, setValue] = createSignal('');
  const [result, setResult] = createSignal<Record<string, number>>();
  const [preview, setPreview] = createSignal<Record<string, number>>();
  const committed = (p: string) => props.g.offsets.find((o) => o.topic === topic().trim() && String(o.partition) === p)?.offset;
  const [forgetting, setForgetting] = createSignal(false);
  const task = useTask();
  const needsValue = () => ['offset', 'timestamp', 'shift'].includes(to());
  const send = (dryRun: boolean) =>
    task.run(async () => {
      const v = to() === 'timestamp' ? Date.parse(value()) : Number(value());
      if (needsValue() && Number.isNaN(v)) throw new Error('Enter a value.');
      const body = { topic: topic().trim(), partitions: partitions().split(',').filter((s) => s.trim()).map(Number), to: to(), value: needsValue() ? v : undefined, dryRun } as OffsetReset;
      (dryRun ? setPreview : setResult)(await resetOffsets({ path: { c: props.c, id: props.id }, body }));
    });
  const submit = async (e: Event) => {
    e.preventDefault();
    setResult(undefined);
    setPreview(undefined);
    if (await send(false)) props.onDone();
  };
  const look = (e: Event) => {
    const form = (e.currentTarget as HTMLButtonElement).form!;
    setResult(undefined);
    setPreview(undefined);
    if (form.reportValidity()) send(true);
  };
  return (
    <>
      <Show when={forgetting()}>
        <Confirm title="Delete offsets" expect={topic().trim()} action="Delete" onClose={() => setForgetting(false)} onConfirm={() => deleteOffsets({ path: { c: props.c, id: props.id }, query: { topic: topic().trim() } }).then(props.onDone)}>
          <div>Deletes what the group has stored for this topic; it starts over there. Kafka refuses while the group still reads the topic.</div>
        </Confirm>
      </Show>
    <form class="form" onSubmit={submit}>
      <Show when={props.g.members.length}>
        <div class="notice">The group has active members. Kafka only accepts a reset once every member has left.</div>
      </Show>
      <Field label="Topic">
        <input type="text" class="mono" required list="reset-topics" value={topic()} onInput={(e) => setTopic(e.currentTarget.value)} />
        <datalist id="reset-topics"><For each={topics()}>{(t) => <option value={t} />}</For></datalist>
      </Field>
      <Field label="Partitions" hint="Comma-separated; empty for all"><input type="text" class="mono" value={partitions()} onInput={(e) => setPartitions(e.currentTarget.value)} /></Field>
      <Field label="Reset to">
        <select value={to()} onChange={(e) => (setValue(''), setTo(e.currentTarget.value as OffsetReset['to']))}>
          <option value="earliest">Earliest</option>
          <option value="latest">Latest</option>
          <option value="offset">Offset</option>
          <option value="timestamp">Time</option>
          <option value="shift">Shift by</option>
        </select>
      </Field>
      <Show when={needsValue()}>
        <Field label={to() === 'timestamp' ? `Time (${zone()})` : to() === 'shift' ? 'Records (negative rewinds)' : 'Offset'}>
          <Show when={to() === 'timestamp'} fallback={<input type="number" required value={value()} onInput={(e) => setValue(e.currentTarget.value)} />}>
            <TimeInput required value={value()} onChange={setValue} />
          </Show>
        </Field>
      </Show>
      <Notice error={task.error()} />
      <Show when={result()}>
        {(r) => <div class="notice">New offsets: <span class="mono">{Object.entries(r()).map(([p, o]) => `${p}→${o}`).join(', ')}</span></div>}
      </Show>
      <Show when={preview()}>
        {(r) => (
          <table aria-label="Preview">
            <thead><tr><th class="num">Partition</th><th class="num">Committed</th><th class="num">Would become</th><th class="num">Change</th></tr></thead>
            <tbody>
              <For each={Object.entries(r())}>
                {([p, o]) => (
                  <tr>
                    <td class="num">{p}</td>
                    <td class="num">{num(committed(p))}</td>
                    <td class="num">{num(o)}</td>
                    <td class="num">{committed(p) == null ? '–' : (o > committed(p)! ? '+' : '') + num(o - committed(p)!)}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        )}
      </Show>
      <div class="row">
        <button type="button" disabled={task.busy()} onClick={look}>Preview</button>
        <button type="submit" class="primary" disabled={task.busy()}>Reset offsets</button>
        <button type="button" disabled={!topic().trim()} onClick={() => setForgetting(true)}>Delete offsets…</button>
      </div>
    </form>
    </>
  );
}

export function GroupPage() {
  const params = useParams();
  const nav = useNavigate();
  const base = () => `/c/${enc(params.c!)}/groups`;
  const [version, reload] = useReload();
  const [deleting, setDeleting] = createSignal(false);
  const group = createMemo(() => (version(), getGroup({ path: { c: params.c!, id: params.id! } })));
  const lag = () => group().offsets.reduce((a, o) => a + (o.lag ?? 0), 0);
  return (
    <Found crumbs={<a href={base()}>Consumer groups</a>} title={params.id} ready={group}>
    <Page crumbs={<a href={base()}>Consumer groups</a>} title={params.id} actions={<button onClick={() => setDeleting(true)}>Delete</button>}>
      <Show when={deleting()}>
        <Confirm title="Delete consumer group" expect={params.id!} action="Delete" onClose={() => setDeleting(false)} onConfirm={() => deleteGroup({ path: { c: params.c!, id: params.id! } }).then(() => nav(base()))}>
          <div>Deletes the group and its offsets. Kafka refuses while the group has members.</div>
        </Confirm>
      </Show>
      <Load>
        <div class="stats">
          <Stat label="State" value={<State state={group().state} />} />
          <Stat label="Type" value={group().groupType ?? 'unknown'} />
          <Stat label="Members" value={group().membersKnown ? num(group().members.length) : '–'} />
          <Stat label="Total lag" value={num(lag())} />
          <Stat label="Coordinator" value={group().coordinator} />
        </div>
        <Tabs base={base() + '/' + enc(params.id!)} items={[['', 'Offsets & lag'], ['members', 'Members'], ...(group().topology ? [['topology', 'Topology'] as [string, string]] : []), ['reset', 'Reset offsets'], ['config', 'Config'], ['acls', 'ACLs']]} />
        <Show when={!params.tab}><SeriesChart load={() => getGroupHistory({ path: { c: params.c!, id: params.id! } })} title="Lag" /><Offsets c={params.c!} g={group()} /></Show>
        <Show when={params.tab === 'members'}><Members g={group()} /></Show>
        <Show when={params.tab === 'topology' && group().topology}>{(t) => <TopologyView c={params.c!} t={t()} />}</Show>
        <Show when={params.tab === 'reset'}><Reset c={params.c!} id={params.id!} g={group()} onDone={reload} /></Show>
        <Show when={params.tab === 'config'}><ConfigTable load={() => getGroupConfig({ path: { c: params.c!, id: params.id! } })} save={(body) => patchGroupConfig({ path: { c: params.c!, id: params.id! }, body })} /></Show>
        <Show when={params.tab === 'acls'}><ResourceAcls c={params.c!} type="GROUP" name={params.id!} /></Show>
      </Load>
    </Page>
    </Found>
  );
}
