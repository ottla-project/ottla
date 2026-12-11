import { useParams } from '@solidjs/router';
import { createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';
import { type Acl, type AclPlan, createAcl, deleteAcl, deleteScramUser, enc, listAcls, listScramUsers, putScramUser, syncAcls } from '../api';
import { Confirm, Drawer, Empty, Field, Load, Mark, Notice, Page, saveCsv, Tabs, useReload, useSearch, useTask } from '../ui';

const RESOURCES = ['TOPIC', 'GROUP', 'CLUSTER', 'TRANSACTIONAL_ID', 'DELEGATION_TOKEN', 'USER'];
const OPERATIONS = ['ALL', 'READ', 'WRITE', 'CREATE', 'DELETE', 'ALTER', 'DESCRIBE', 'CLUSTER_ACTION', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS', 'IDEMPOTENT_WRITE'];

function Select(props: { label: string; value: string; options: string[]; set: (v: string) => void }) {
  return (
    <Field label={props.label}>
      <select value={props.value} onChange={(e) => props.set(e.currentTarget.value)}>
        <For each={props.options}>{(o) => <option value={o}>{o}</option>}</For>
      </select>
    </Field>
  );
}

function CreateAcl(props: { c: string; onClose: () => void; onDone: () => void }) {
  const [acl, setAcl] = createSignal<Acl>({ resourceType: 'TOPIC', resourceName: '', patternType: 'LITERAL', principal: 'User:', host: '*', operation: 'READ', permission: 'ALLOW' });
  const set = (k: keyof Acl) => (v: string) => setAcl({ ...acl(), [k]: v });
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => createAcl({ path: { c: props.c }, body: acl() }))) props.onDone();
  };
  return (
    <Drawer title="Create ACL" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="Principal" hint="User:name, or User:* for everyone"><input type="text" class="mono" required autofocus value={acl().principal} onInput={(e) => set('principal')(e.currentTarget.value)} /></Field>
        <Select label="Resource type" value={acl().resourceType} options={RESOURCES} set={set('resourceType')} />
        <Field label="Resource name" hint="kafka-cluster for the cluster resource"><input type="text" class="mono" required value={acl().resourceName} onInput={(e) => set('resourceName')(e.currentTarget.value)} /></Field>
        <Select label="Pattern" value={acl().patternType} options={['LITERAL', 'PREFIXED']} set={set('patternType')} />
        <Select label="Operation" value={acl().operation} options={OPERATIONS} set={set('operation')} />
        <Select label="Permission" value={acl().permission} options={['ALLOW', 'DENY']} set={set('permission')} />
        <Field label="Host"><input type="text" class="mono" required value={acl().host} onInput={(e) => set('host')(e.currentTarget.value)} /></Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Create</button></div>
      </form>
    </Drawer>
  );
}

const say = (a: Acl) => `${a.permission} ${a.principal} ${a.operation} on ${a.resourceType} ${a.resourceName}${a.patternType === 'LITERAL' ? '' : ' (' + a.patternType + ')'}`;

/** The bindings a client of one kind needs, as Kafka's own tools grant them. */
export function bundle(kind: string, f: { principal: string; host: string; topics: string[]; prefixed: boolean; group: string; txId: string; idempotent: boolean; outputs: string[] }): Acl[] {
  const on = (resourceType: string, resourceName: string, patternType: string, ops: string[]) =>
    ops.map((operation) => ({ resourceType, resourceName, patternType, principal: f.principal, host: f.host, operation, permission: 'ALLOW' }));
  const pattern = f.prefixed ? 'PREFIXED' : 'LITERAL';
  const topics = (names: string[], ops: string[]) => names.flatMap((t) => on('TOPIC', t, pattern, ops));
  if (kind === 'consumer') return [...topics(f.topics, ['READ', 'DESCRIBE']), ...(f.group ? on('GROUP', f.group, pattern, ['READ']) : [])];
  if (kind === 'producer')
    return [
      ...topics(f.topics, ['WRITE', 'DESCRIBE', 'CREATE']),
      ...(f.txId ? on('TRANSACTIONAL_ID', f.txId, pattern, ['WRITE', 'DESCRIBE']) : []),
      ...(f.idempotent ? on('CLUSTER', 'kafka-cluster', 'LITERAL', ['IDEMPOTENT_WRITE']) : []),
    ];
  // Kafka Streams: reads its inputs, writes its outputs, and owns everything named after the application.
  return [
    ...f.topics.flatMap((t) => on('TOPIC', t, 'LITERAL', ['READ', 'DESCRIBE'])),
    ...f.outputs.flatMap((t) => on('TOPIC', t, 'LITERAL', ['WRITE', 'DESCRIBE'])),
    ...(f.group ? [...on('TOPIC', f.group, 'PREFIXED', ['ALL']), ...on('GROUP', f.group, 'PREFIXED', ['ALL']), ...on('TRANSACTIONAL_ID', f.group, 'PREFIXED', ['ALL'])] : []),
  ];
}

function CreateBundle(props: { c: string; onClose: () => void; onDone: () => void }) {
  const [kind, setKind] = createSignal('consumer');
  const [f, setF] = createSignal({ principal: 'User:', host: '*', topics: '', prefixed: false, group: '', txId: '', idempotent: false, outputs: '' });
  const set = (k: string) => (v: string | boolean) => setF({ ...f(), [k]: v });
  const names = (s: string) => s.split(/[\s,]+/).filter(Boolean);
  const acls = () => bundle(kind(), { ...f(), principal: f().principal.trim(), topics: names(f().topics), outputs: names(f().outputs), group: f().group.trim(), txId: f().txId.trim() });
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => syncAcls({ path: { c: props.c }, body: { acls: acls() } }))) props.onDone();
  };
  const text = (label: string, k: 'principal' | 'host' | 'topics' | 'group' | 'txId' | 'outputs', hint?: string, required = false) => (
    <Field label={label} hint={hint}><input type="text" class="mono" required={required} value={f()[k]} onInput={(e) => set(k)(e.currentTarget.value)} /></Field>
  );
  return (
    <Drawer title="Create ACLs for a client" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="Client">
          <select aria-label="Client" value={kind()} onChange={(e) => setKind(e.currentTarget.value)}>
            <option value="consumer">Consumer</option>
            <option value="producer">Producer</option>
            <option value="streams">Kafka Streams application</option>
          </select>
        </Field>
        {text('Principal', 'principal', 'User:name', true)}
        {text('Host', 'host', undefined, true)}
        {text(kind() === 'streams' ? 'Input topics' : 'Topics', 'topics', 'Separated by commas or spaces', kind() !== 'streams')}
        <Show when={kind() === 'streams'}>{text('Output topics', 'outputs', 'Separated by commas or spaces')}</Show>
        <Show when={kind() === 'consumer'}>{text('Consumer group', 'group')}</Show>
        <Show when={kind() === 'streams'}>{text('Application ID', 'group', 'Its internal topics, group and transactions are granted by this prefix', true)}</Show>
        <Show when={kind() === 'producer'}>
          {text('Transactional ID', 'txId', 'Empty when the producer has no transactions')}
          <label class="check"><input type="checkbox" checked={f().idempotent} onChange={(e) => set('idempotent')(e.currentTarget.checked)} />Idempotent writes (cluster IDEMPOTENT_WRITE)</label>
        </Show>
        <Show when={kind() !== 'streams'}>
          <label class="check"><input type="checkbox" checked={f().prefixed} onChange={(e) => set('prefixed')(e.currentTarget.checked)} />Names are prefixes</label>
        </Show>
        <div class="meta">{acls().length} bindings; those that exist already are left alone.</div>
        <pre aria-label="Bindings">{acls().map(say).join('\n')}</pre>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy() || !acls().length}>Create</button></div>
      </form>
    </Drawer>
  );
}

/** Rows of a CSV, quotes handled, as this page exports it. */
export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  let [row, cell, quoted] = [[] as string[], '', false];
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (quoted) {
      if (ch === '"' && text[i + 1] === '"') (cell += '"'), i++;
      else if (ch === '"') quoted = false;
      else cell += ch;
    } else if (ch === '"') quoted = true;
    else if (ch === ',') row.push(cell), (cell = '');
    else if (ch === '\n' || ch === '\r') {
      if (ch === '\r' && text[i + 1] === '\n') i++;
      row.push(cell), rows.push(row), (row = []), (cell = '');
    } else cell += ch;
  }
  if (cell || row.length) row.push(cell), rows.push(row);
  return rows.filter((r) => r.some((c) => c.trim()));
}

/** Makes the cluster's ACLs match a CSV: shows what would change, then applies it. */
function SyncCsv(props: { c: string; onClose: () => void; onDone: () => void }) {
  const [acls, setAcls] = createSignal<Acl[]>();
  const [remove, setRemove] = createSignal(false);
  const [plan, setPlan] = createSignal<AclPlan>();
  const task = useTask();
  // Passed in where they were just set: a signal reads its old value until the next flush.
  const send = (dryRun: boolean, list = acls(), del = remove()) => syncAcls({ path: { c: props.c }, body: { acls: list!, delete: del, dryRun } });
  const toggle = (del: boolean) => (setRemove(del), task.run(async () => setPlan(acls() ? await send(true, acls(), del) : undefined)));
  const read = (file: File | undefined) =>
    task.run(async () => {
      setPlan(undefined);
      setAcls(undefined);
      if (!file) return;
      const [head, ...rows] = parseCsv(await file.text());
      const at = COLUMNS.map((k) => head.findIndex((h) => h.trim() === k));
      if (at.includes(-1)) throw new Error('The first line must name the columns: ' + COLUMNS.join(', '));
      const list = rows.map((r) => Object.fromEntries(COLUMNS.map((k, i) => [k, (r[at[i]] ?? '').trim()])) as Acl);
      setAcls(list);
      setPlan(await send(true, list));
    });
  const apply = async () => {
    if (await task.run(() => send(false))) props.onDone();
  };
  return (
    <Drawer title="Sync ACLs from CSV" onClose={props.onClose}>
      <Field label="CSV file" hint="The columns Export CSV writes"><input type="file" accept=".csv,text/csv" aria-label="CSV file" onChange={(e) => read(e.currentTarget.files?.[0])} /></Field>
      <label class="check"><input type="checkbox" checked={remove()} onChange={(e) => toggle(e.currentTarget.checked)} />Delete the bindings the file does not have</label>
      <Notice error={task.error()} />
      <Show when={plan()}>
        {(p) => (
          <>
            <div class="meta" role="status">{acls()!.length} in the file · {p().create.length} to create · {p().delete.length} to delete</div>
            <Show when={p().create.length + p().delete.length} fallback={<Empty>Nothing would change.</Empty>}>
              <pre>{[...p().create.map((a) => '+ ' + say(a)), ...p().delete.map((a) => '- ' + say(a))].join('\n')}</pre>
            </Show>
            <div class="row end"><button class="primary" disabled={task.busy() || !(p().create.length + p().delete.length)} onClick={apply}>Apply</button></div>
          </>
        )}
      </Show>
    </Drawer>
  );
}

/** Without an authorizer the broker refuses every ACL request, so lists give way to the reason. */
const failed = (err: unknown) => {
  const m = String((err as Error)?.message ?? err);
  return m.includes('SecurityDisabled') ? <Empty>This cluster has no authorizer, so it keeps no ACLs. Set authorizer.class.name on the brokers to use them.</Empty> : <div class="notice danger" role="alert">{m}</div>;
};

const COLUMNS: (keyof Acl)[] = ['principal', 'resourceType', 'resourceName', 'patternType', 'operation', 'permission', 'host'];

/** The bindings that apply to one topic or group: its own, prefixes of its name, and the wildcard. */
export function ResourceAcls(props: { c: string; type: 'TOPIC' | 'GROUP'; name: string }) {
  const acls = createMemo(() => listAcls({ path: { c: props.c } }));
  const hits = () => acls().filter((a) => a.resourceType === props.type && (a.patternType === 'PREFIXED' ? props.name.startsWith(a.resourceName) : a.resourceName === props.name || a.resourceName === '*'));
  return (
    <Errored fallback={(err) => failed(err())}>
      <Loading fallback={<div class="meta">Loading…</div>}>
        <Show when={hits().length} fallback={<Empty>No ACL names this {props.type.toLowerCase()}. <a href={`/c/${enc(props.c)}/acls`}>All ACLs</a></Empty>}>
          <table>
            <thead><tr><th>Principal</th><th>Matches</th><th>Operation</th><th>Permission</th><th>Host</th></tr></thead>
            <tbody>
              <For each={hits()}>
                {(a) => (
                  <tr>
                    <td class="mono">{a.principal}</td>
                    <td><span class="mono">{a.resourceName}</span> <Show when={a.patternType !== 'LITERAL'}><Mark>{a.patternType}</Mark></Show></td>
                    <td>{a.operation}</td>
                    <td><Mark status={a.permission === 'ALLOW' ? 'success' : 'danger'}>{a.permission}</Mark></td>
                    <td class="mono">{a.host}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <div class="meta">Edit these on the <a href={`/c/${enc(props.c)}/acls`}>ACLs</a> page.</div>
        </Show>
      </Loading>
    </Errored>
  );
}

function Acls(props: { c: string; principal?: string }) {
  const [version, reload] = useReload();
  const acls = createMemo(() => (version(), listAcls({ path: { c: props.c } })));
  const [q, setQ] = createSignal('');
  const [creating, setCreating] = createSignal<'one' | 'bundle' | 'csv'>();
  const [removing, setRemoving] = createSignal<Acl>();
  const shown = () => acls().filter((a) => (!props.principal || a.principal === props.principal) && (a.principal + ' ' + a.resourceName).toLowerCase().includes(q().toLowerCase()));
  const done = () => (setCreating(undefined), reload());
  return (
    <Errored fallback={(err) => failed(err())}>
      <div class="row">
        <input type="search" placeholder="Search principal or resource" aria-label="Search" style={{ width: '260px' }} value={q()} onInput={(e) => setQ(e.currentTarget.value)} />
        <span class="grow" />
        <button onClick={() => saveCsv('acls-' + props.c, COLUMNS, shown().map((a) => COLUMNS.map((k) => a[k])))}>Export CSV</button>
        <button onClick={() => setCreating('csv')}>Sync from CSV…</button>
        <button onClick={() => setCreating('bundle')}>Create for a client…</button>
        <button class="primary" onClick={() => setCreating('one')}>Create ACL</button>
      </div>
      <Show when={creating() === 'one'}><CreateAcl c={props.c} onClose={() => setCreating(undefined)} onDone={done} /></Show>
      <Show when={creating() === 'bundle'}><CreateBundle c={props.c} onClose={() => setCreating(undefined)} onDone={done} /></Show>
      <Show when={creating() === 'csv'}><SyncCsv c={props.c} onClose={() => setCreating(undefined)} onDone={done} /></Show>
      <Show when={removing()}>
        {(a) => (
          <Confirm title="Delete ACL" action="Delete" onClose={() => setRemoving(undefined)} onConfirm={() => deleteAcl({ path: { c: props.c }, body: a() }).then(reload)}>
            <div class="mono">{a().permission} {a().principal} {a().operation} on {a().resourceType} {a().resourceName} ({a().patternType})</div>
          </Confirm>
        )}
      </Show>
      <Loading fallback={<div class="meta">Loading…</div>}>
        <Show when={shown().length} fallback={<Empty>No ACLs match.</Empty>}>
          <table>
            <thead><tr><th>Principal</th><th>Resource</th><th>Pattern</th><th>Operation</th><th>Permission</th><th>Host</th><th /></tr></thead>
            <tbody>
              <For each={shown()}>
                {(a) => (
                  <tr>
                    <td class="mono">{a.principal}</td>
                    <td><Mark>{a.resourceType}</Mark> <span class="mono">{a.resourceName}</span></td>
                    <td>{a.patternType}</td>
                    <td>{a.operation}</td>
                    <td><Mark status={a.permission === 'ALLOW' ? 'success' : 'danger'}>{a.permission}</Mark></td>
                    <td class="mono">{a.host}</td>
                    <td><button onClick={() => setRemoving(a)}>Delete</button></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Loading>
    </Errored>
  );
}

function SetScram(props: { c: string; onClose: () => void; onDone: () => void }) {
  const [user, setUser] = createSignal('');
  const [mechanism, setMechanism] = createSignal('SCRAM-SHA-512');
  const [password, setPassword] = createSignal('');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => putScramUser({ path: { c: props.c, user: user().trim() }, body: { mechanism: mechanism(), password: password() } }))) props.onDone();
  };
  return (
    <Drawer title="Set SCRAM credential" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="User" hint="An existing user's credential for the mechanism is replaced"><input type="text" class="mono" required autofocus value={user()} onInput={(e) => setUser(e.currentTarget.value)} /></Field>
        <Select label="Mechanism" value={mechanism()} options={['SCRAM-SHA-256', 'SCRAM-SHA-512']} set={setMechanism} />
        <Field label="Password"><input type="password" required autocomplete="new-password" value={password()} onInput={(e) => setPassword(e.currentTarget.value)} /></Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Save</button></div>
      </form>
    </Drawer>
  );
}

function Scram(props: { c: string }) {
  const [version, reload] = useReload();
  const users = createMemo(() => (version(), listScramUsers({ path: { c: props.c } })));
  const [setting, setSetting] = createSignal(false);
  const [removing, setRemoving] = createSignal<{ user: string; mechanism: string }>();
  return (
    <>
      <div class="row"><span class="grow" /><button class="primary" onClick={() => setSetting(true)}>Set credential</button></div>
      <Show when={setting()}><SetScram c={props.c} onClose={() => setSetting(false)} onDone={() => (setSetting(false), reload())} /></Show>
      <Show when={removing()}>
        {(r) => (
          <Confirm title="Delete SCRAM credential" expect={r().user} action="Delete" onClose={() => setRemoving(undefined)} onConfirm={() => deleteScramUser({ path: { c: props.c, user: r().user }, query: { mechanism: r().mechanism } }).then(reload)}>
            <div>{r().user} can no longer sign in with {r().mechanism}.</div>
          </Confirm>
        )}
      </Show>
      <Load>
        <Show when={users().length} fallback={<Empty>No SCRAM users.</Empty>}>
          <table>
            <thead><tr><th>User</th><th>Mechanism</th><th class="num">Iterations</th><th /></tr></thead>
            <tbody>
              <For each={users().flatMap((u) => u.credentials.map((c) => ({ user: u.name, ...c })))}>
                {(r) => (
                  <tr>
                    <td class="mono">{r.user}</td>
                    <td>{r.mechanism}</td>
                    <td class="num">{r.iterations}</td>
                    <td><button onClick={() => setRemoving(r)}>Delete</button></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Load>
    </>
  );
}

/** Who holds bindings, and how many of each kind. */
function Principals(props: { c: string }) {
  const acls = createMemo(() => listAcls({ path: { c: props.c } }));
  const [sp, setSp] = useSearch();
  const rows = () => {
    const by = new Map<string, Acl[]>();
    for (const a of acls()) by.set(a.principal, [...(by.get(a.principal) ?? []), a]);
    return [...by].sort(([a], [b]) => a.localeCompare(b));
  };
  const count = (list: Acl[], type: string) => new Set(list.filter((a) => a.resourceType === type).map((a) => a.resourceName + a.patternType)).size;
  return (
    <Show when={sp().get('principal')} fallback={
      <Errored fallback={(err) => failed(err())}>
        <Loading fallback={<div class="meta">Loading…</div>}>
          <Show when={rows().length} fallback={<Empty>No principal has an ACL.</Empty>}>
            <table>
              <thead><tr><th>Principal</th><th class="num">Bindings</th><th class="num">Topics</th><th class="num">Groups</th><th class="num">Denies</th></tr></thead>
              <tbody>
                <For each={rows()}>
                  {([p, list]) => (
                    <tr>
                      <td class="mono"><a href={`/c/${enc(props.c)}/acls/principals?principal=${encodeURIComponent(p)}`}>{p}</a></td>
                      <td class="num">{list.length}</td>
                      <td class="num">{count(list, 'TOPIC')}</td>
                      <td class="num">{count(list, 'GROUP')}</td>
                      <td class="num">{list.filter((a) => a.permission === 'DENY').length}</td>
                    </tr>
                  )}
                </For>
              </tbody>
            </table>
          </Show>
        </Loading>
      </Errored>
    }>
      {(p) => (
        <>
          <div class="row"><button onClick={() => setSp({ principal: undefined })}>All principals</button><span class="mono">{p()}</span></div>
          <Acls c={props.c} principal={p()} />
        </>
      )}
    </Show>
  );
}

export function AclPage() {
  const params = useParams();
  return (
    <Page crumbs={params.c} title="ACLs">
      <Tabs base={`/c/${enc(params.c!)}/acls`} items={[['', 'ACLs'], ['principals', 'Principals'], ['scram', 'SCRAM users']]} />
      <Show when={params.tab === 'scram'}><Scram c={params.c!} /></Show>
      <Show when={params.tab === 'principals'}><Principals c={params.c!} /></Show>
      <Show when={!params.tab}><Acls c={params.c!} /></Show>
    </Page>
  );
}
