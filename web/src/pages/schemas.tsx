import { useLocation, useNavigate, useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { checkSchema, type Compatibility, deleteSchemaVersion, deleteSubject, enc, getDefaultCompatibility, getSubject, listSchemaContexts, listSchemas, parseSchema, registerSchema, type SchemaDetail, type SchemaVersion, setDefaultCompatibility, setSubjectCompatibility } from '../api';
import { Code, CodeInput, jsonProblem } from '../code';
import { Confirm, Drawer, Empty, Field, Load, Mark, Notice, num, Page, Stat, useReload, useTask, useVerdict } from '../ui';

const LEVELS = ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE'];
const TYPES = ['AVRO', 'JSON', 'PROTOBUF'];

/** Avro and JSON schemas are JSON; Protobuf is already text. */
function pretty(s: SchemaVersion) {
  if (s.schemaType === 'PROTOBUF') return s.schema;
  try {
    return JSON.stringify(JSON.parse(s.schema), null, 2);
  } catch {
    return s.schema;
  }
}

/** Line diff by longest common subsequence: [' ' | '-' | '+', line]. */
export function diff(a: string[], b: string[]): [string, string][] {
  // The table below is a.length by b.length: past this, one side removed and the other added.
  if (a.length * b.length > 4_000_000) return [...a.map((l): [string, string] => ['-', l]), ...b.map((l): [string, string] => ['+', l])];
  const lcs = Array.from({ length: a.length + 1 }, () => new Array<number>(b.length + 1).fill(0));
  for (let i = a.length - 1; i >= 0; i--) for (let j = b.length - 1; j >= 0; j--) lcs[i][j] = a[i] === b[j] ? lcs[i + 1][j + 1] + 1 : Math.max(lcs[i + 1][j], lcs[i][j + 1]);
  const out: [string, string][] = [];
  let i = 0;
  let j = 0;
  while (i < a.length || j < b.length) {
    if (i < a.length && j < b.length && a[i] === b[j]) out.push([' ', a[i++]]), j++;
    else if (j < b.length && (i === a.length || lcs[i][j + 1] >= lcs[i + 1][j])) out.push(['+', b[j++]]);
    else out.push(['-', a[i++]]);
  }
  return out;
}

/** Registers a new subject (no `from`) or a new version of one. */
function Register(props: { c: string; from?: SchemaVersion; onClose: () => void; onDone: (subject: string) => void }) {
  const [subject, setSubject] = createSignal(props.from?.subject ?? '');
  const [type, setType] = createSignal(props.from?.schemaType ?? 'AVRO');
  const [schema, setSchema] = createSignal(props.from ? pretty(props.from) : '');
  const [verdict, setVerdict] = createSignal<Compatibility>();
  const task = useTask();
  const id = () => ({ c: props.c, subject: subject().trim() });
  const body = () => ({ schemaType: type(), schema: schema(), references: props.from?.references ?? [] });
  const check = () => task.run(async () => setVerdict(await checkSchema({ path: id(), body: body() })));
  const syntax = () => (type() === 'PROTOBUF' ? undefined : jsonProblem(schema()));
  // Text that is well-formed goes to the server's parser, which knows what a schema is.
  const refused = useVerdict(() => (schema().trim() && !syntax() ? type() + schema() : undefined), () => parseSchema({ path: { c: props.c }, body: body() }));
  const problem = () => syntax() ?? (refused() ? { message: refused()! } : undefined);
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => registerSchema({ path: id(), body: body() }))) props.onDone(subject().trim());
  };
  return (
    <Drawer title={props.from ? 'New version' : 'Create schema'} onClose={props.onClose}>
      <form onSubmit={submit}>
        <Field label="Subject" hint={props.from ? undefined : 'By convention <topic>-key or <topic>-value'}>
          <input type="text" class="mono" required autofocus disabled={!!props.from} value={subject()} onInput={(e) => setSubject(e.currentTarget.value)} />
        </Field>
        <Field label="Type">
          <select value={type()} disabled={!!props.from} onChange={(e) => setType(e.currentTarget.value)}>
            <For each={TYPES}>{(t) => <option value={t}>{t}</option>}</For>
          </select>
        </Field>
        <Field label="Schema"><CodeInput label="Schema" lang={type() === 'PROTOBUF' ? 'proto' : 'json'} rows={22} required problem={problem()} value={schema()} onInput={(v) => (setVerdict(undefined), setSchema(v))} /></Field>
        <Notice error={task.error()} />
        <Show when={verdict()}>
          {(v) => (
            <div class="notice">
              <Mark status={v().is_compatible ? 'success' : 'danger'}>{v().is_compatible ? 'Compatible' : 'Not compatible'}</Mark>
              <For each={v().messages}>{(m) => <div class="mono">{m}</div>}</For>
            </div>
          )}
        </Show>
        <div class="row end">
          <Show when={props.from}><button type="button" disabled={task.busy()} onClick={check}>Check compatibility</button></Show>
          <button type="submit" class="primary" disabled={task.busy()}>Register</button>
        </div>
      </form>
    </Drawer>
  );
}

export function Schemas() {
  const params = useParams();
  const loc = useLocation();
  const nav = useNavigate();
  const sp = createMemo(() => new URLSearchParams(loc.search));
  const page = () => Number(sp().get('page') ?? 0);
  const SIZE = 50;
  const setSp = (patch: Record<string, string | undefined>) => {
    const next = new URLSearchParams(loc.search);
    for (const [k, v] of Object.entries(patch)) v === undefined ? next.delete(k) : next.set(k, v);
    nav(loc.pathname + (next.size ? '?' + next : ''), { replace: true, scroll: false });
  };
  const [version, reload] = useReload();
  const subjects = createMemo(() => (version(), listSchemas({ path: { c: params.c! }, query: { q: sp().get('q') ?? '', page: page(), size: SIZE, context: sp().get('context') ?? undefined } })));
  const contexts = createMemo(() => listSchemaContexts({ path: { c: params.c! } }));
  const level = createMemo(() => (version(), getDefaultCompatibility({ path: { c: params.c! } })));
  const [creating, setCreating] = createSignal(false);
  const task = useTask();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const search = (q: string) => {
    clearTimeout(timer);
    timer = setTimeout(() => setSp({ q: q || undefined, page: undefined }), 200);
  };
  return (
    <Page crumbs={params.c} title="Schemas" actions={<button class="primary" onClick={() => setCreating(true)}>Create schema</button>}>
      <Show when={creating()}>
        <Register c={params.c!} onClose={() => setCreating(false)} onDone={(s) => nav(`/c/${enc(params.c!)}/schemas/${enc(s)}`)} />
      </Show>
      <div class="row">
        <input type="search" placeholder="Search subject" aria-label="Search subject" style={{ width: '260px' }} value={sp().get('q') ?? ''} onInput={(e) => search(e.currentTarget.value)} />
        <Load>
          <Show when={contexts().length > 1}>
            <select aria-label="Context" value={sp().get('context') ?? '.'} onChange={(e) => setSp({ context: e.currentTarget.value === '.' ? undefined : e.currentTarget.value, page: undefined })}>
              <For each={contexts()}>{(x) => <option value={x}>{x === '.' ? 'Default context' : 'Context ' + x}</option>}</For>
            </select>
          </Show>
        </Load>
        <span class="grow" />
        <Load>
          <label class="check">
            Global compatibility
            <select aria-label="Global compatibility" value={level()} disabled={task.busy()} onChange={(e) => { const v = e.currentTarget.value; task.run(() => setDefaultCompatibility({ path: { c: params.c! }, body: { level: v } }).then(reload)); }}>
              <For each={LEVELS}>{(l) => <option value={l}>{l}</option>}</For>
            </select>
          </label>
        </Load>
      </div>
      <Notice error={task.error()} />
      <Load>
        <Show when={subjects().items.length} fallback={<Empty>No subjects match.</Empty>}>
          <table>
            <thead><tr><th>Subject</th><th>Type</th><th class="num">Latest version</th><th class="num">Schema ID</th></tr></thead>
            <tbody>
              <For each={subjects().items}>
                {(s) => (
                  <tr>
                    <td><a href={`/c/${enc(params.c!)}/schemas/${enc(s.subject)}`}>{s.subject}</a></td>
                    <td><Mark>{s.schemaType}</Mark></td>
                    <td class="num">{s.version}</td>
                    <td class="num">{s.uuid ?? s.id}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <div class="row" style={{ 'justify-content': 'flex-end', 'margin-top': '8px' }}>
            <span class="meta">{num(page() * SIZE + 1)}–{num(page() * SIZE + subjects().items.length)} / {num(subjects().total)}</span>
            <button disabled={page() === 0} onClick={() => setSp({ page: page() > 1 ? String(page() - 1) : undefined })}>Previous</button>
            <button disabled={(page() + 1) * SIZE >= subjects().total} onClick={() => setSp({ page: String(page() + 1) })}>Next</button>
          </div>
        </Show>
      </Load>
    </Page>
  );
}

function Versions(props: { c: string; subject: string; d: SchemaDetail; onChange: () => void; onGone: () => void }) {
  const latest = () => props.d.versions[props.d.versions.length - 1];
  const [shown, setShown] = createSignal<number>();
  const [against, setAgainst] = createSignal<number>();
  const [dialog, setDialog] = createSignal<'new' | 'delete' | 'version'>();
  const [permanent, setPermanent] = createSignal(false);
  const task = useTask();
  const by = (v: number | undefined) => props.d.versions.find((x) => x.version === v);
  const current = () => by(shown()) ?? latest();
  const close = () => setDialog(undefined);
  const lines = () => (by(against()) ? diff(pretty(by(against())!).split('\n'), pretty(current()).split('\n')) : undefined);
  return (
    <>
      <div class="stats">
        <Stat label="Type" value={latest().schemaType} />
        <Stat label="Latest version" value={latest().version} />
        <Stat label="Schema ID" value={current().uuid ?? current().id} />
      </div>
      <Notice error={task.error()} />
      <div class="row">
        <select aria-label="Version" value={String(current().version)} onChange={(e) => setShown(Number(e.currentTarget.value))}>
          <For each={[...props.d.versions].reverse()}>{(v) => <option value={String(v.version)}>Version {v.version}</option>}</For>
        </select>
        <select aria-label="Compare with" value={String(against() ?? '')} onChange={(e) => setAgainst(e.currentTarget.value ? Number(e.currentTarget.value) : undefined)}>
          <option value="">No comparison</option>
          <For each={props.d.versions.filter((v) => v.version !== current().version)}>{(v) => <option value={String(v.version)}>Compare with version {v.version}</option>}</For>
        </select>
        <label class="check">
          Compatibility
          <select aria-label="Compatibility" value={props.d.compatibility} disabled={task.busy()} onChange={(e) => { const v = e.currentTarget.value; task.run(() => setSubjectCompatibility({ path: { c: props.c, subject: props.subject }, body: { level: v } }).then(props.onChange)); }}>
            <For each={LEVELS}>{(l) => <option value={l}>{l}</option>}</For>
          </select>
        </label>
        <span class="grow" />
        <button class="primary" onClick={() => setDialog('new')}>New version</button>
        <button onClick={() => setDialog('version')}>Delete version {current().version}</button>
        <button onClick={() => setDialog('delete')}>Delete subject</button>
      </div>
      <Show when={dialog() === 'new'}><Register c={props.c} from={latest()} onClose={close} onDone={() => (close(), setShown(undefined), props.onChange())} /></Show>
      <Show when={dialog() === 'version'}>
        <Confirm title={`Delete version ${current().version}`} action="Delete" onClose={close} onConfirm={() => deleteSchemaVersion({ path: { c: props.c, subject: props.subject, version: current().version } }).then(() => (setShown(undefined), props.d.versions.length > 1 ? props.onChange() : props.onGone()))}>
          <div>Producers and consumers that still use schema ID {current().id} keep working; the version can no longer be looked up by subject.</div>
        </Confirm>
      </Show>
      <Show when={dialog() === 'delete'}>
        <Confirm title="Delete subject" expect={props.d.subject} action="Delete" onClose={close} onConfirm={() => deleteSubject({ path: { c: props.c, subject: props.subject }, query: { permanent: permanent() } }).then(props.onGone)}>
          <div>{permanent() ? 'Deletes every version of the subject for good.' : 'Soft-deletes every version: the subject leaves the lists, its schema IDs still resolve, and registering it again brings it back.'}</div>
          <label class="check"><input type="checkbox" checked={permanent()} onChange={(e) => setPermanent(e.currentTarget.checked)} />Delete permanently</label>
        </Confirm>
      </Show>
      <Show when={current().references.length}>
        <div class="meta">References: {current().references.map((r) => `${r.name} → ${r.subject} v${r.version}`).join(', ')}</div>
      </Show>
      <Code text={pretty(current())} ops={lines()} lang={current().schemaType === 'PROTOBUF' ? 'proto' : 'json'} />
    </>
  );
}

export function Schema() {
  const params = useParams();
  const nav = useNavigate();
  const base = () => `/c/${enc(params.c!)}/schemas`;
  const [version, reload] = useReload();
  const detail = createMemo(() => (version(), getSubject({ path: { c: params.c!, subject: params.subject! } })));
  return (
    <Page crumbs={<a href={base()}>Schemas</a>} title={params.subject}>
      <Load><Versions c={params.c!} subject={params.subject!} d={detail()} onChange={reload} onGone={() => nav(base())} /></Load>
    </Page>
  );
}
