import { useParams } from '@solidjs/router';
import { createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';
import { type Acl, del, enc, get, post, put, type ScramUser } from '../api';
import { Confirm, Drawer, Empty, Field, Load, Mark, Notice, Page, saveCsv, Tabs, useReload, useTask } from '../ui';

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

function CreateAcl(props: { path: string; onClose: () => void; onDone: () => void }) {
  const [acl, setAcl] = createSignal<Acl>({ resourceType: 'TOPIC', resourceName: '', patternType: 'LITERAL', principal: 'User:', host: '*', operation: 'READ', permission: 'ALLOW' });
  const set = (k: keyof Acl) => (v: string) => setAcl({ ...acl(), [k]: v });
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => post(props.path, acl()))) props.onDone();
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

/** Without an authorizer the broker refuses every ACL request, so lists give way to the reason. */
const failed = (err: unknown) => {
  const m = String((err as Error)?.message ?? err);
  return m.includes('SecurityDisabled') ? <Empty>This cluster has no authorizer, so it keeps no ACLs. Set authorizer.class.name on the brokers to use them.</Empty> : <div class="notice danger" role="alert">{m}</div>;
};

const COLUMNS: (keyof Acl)[] = ['principal', 'resourceType', 'resourceName', 'patternType', 'operation', 'permission', 'host'];

/** The bindings that apply to one topic or group: its own, prefixes of its name, and the wildcard. */
export function ResourceAcls(props: { c: string; type: 'TOPIC' | 'GROUP'; name: string }) {
  const acls = createMemo(() => get<Acl[]>(`/clusters/${enc(props.c)}/acls`));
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

function Acls(props: { c: string }) {
  const path = () => `/clusters/${enc(props.c)}/acls`;
  const [version, reload] = useReload();
  const acls = createMemo(() => (version(), get<Acl[]>(path())));
  const [q, setQ] = createSignal('');
  const [creating, setCreating] = createSignal(false);
  const [removing, setRemoving] = createSignal<Acl>();
  const shown = () => acls().filter((a) => (a.principal + ' ' + a.resourceName).toLowerCase().includes(q().toLowerCase()));
  return (
    <Errored fallback={(err) => failed(err())}>
      <div class="row">
        <input type="search" placeholder="Search principal or resource" aria-label="Search" style={{ width: '260px' }} value={q()} onInput={(e) => setQ(e.currentTarget.value)} />
        <span class="grow" />
        <button onClick={() => saveCsv('acls-' + props.c, COLUMNS, shown().map((a) => COLUMNS.map((k) => a[k])))}>Export CSV</button>
        <button class="primary" onClick={() => setCreating(true)}>Create ACL</button>
      </div>
      <Show when={creating()}><CreateAcl path={path()} onClose={() => setCreating(false)} onDone={() => (setCreating(false), reload())} /></Show>
      <Show when={removing()}>
        {(a) => (
          <Confirm title="Delete ACL" action="Delete" onClose={() => setRemoving(undefined)} onConfirm={() => del(path(), a()).then(reload)}>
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

function SetScram(props: { path: string; onClose: () => void; onDone: () => void }) {
  const [user, setUser] = createSignal('');
  const [mechanism, setMechanism] = createSignal('SCRAM-SHA-512');
  const [password, setPassword] = createSignal('');
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => put(`${props.path}/${enc(user().trim())}`, { mechanism: mechanism(), password: password() }))) props.onDone();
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
  const path = () => `/clusters/${enc(props.c)}/scram`;
  const [version, reload] = useReload();
  const users = createMemo(() => (version(), get<ScramUser[]>(path())));
  const [setting, setSetting] = createSignal(false);
  const [removing, setRemoving] = createSignal<{ user: string; mechanism: string }>();
  return (
    <>
      <div class="row"><span class="grow" /><button class="primary" onClick={() => setSetting(true)}>Set credential</button></div>
      <Show when={setting()}><SetScram path={path()} onClose={() => setSetting(false)} onDone={() => (setSetting(false), reload())} /></Show>
      <Show when={removing()}>
        {(r) => (
          <Confirm title="Delete SCRAM credential" expect={r().user} action="Delete" onClose={() => setRemoving(undefined)} onConfirm={() => del(`${path()}/${enc(r().user)}?mechanism=${r().mechanism}`).then(reload)}>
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

export function AclPage() {
  const params = useParams();
  return (
    <Page crumbs={params.c} title="ACLs">
      <Tabs base={`/c/${enc(params.c!)}/acls`} items={[['', 'ACLs'], ['scram', 'SCRAM users']]} />
      <Show when={params.tab === 'scram'} fallback={<Acls c={params.c!} />}><Scram c={params.c!} /></Show>
    </Page>
  );
}
