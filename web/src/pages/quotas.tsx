import { useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get, post, type Quota } from '../api';
import { Drawer, Empty, Field, Load, Notice, num, Page, useReload, useTask } from '../ui';

const KEYS = ['producer_byte_rate', 'consumer_byte_rate', 'request_percentage', 'controller_mutation_rate', 'connection_creation_rate'];
const entity = (q: Quota) => Object.entries(q.entity).map(([t, n]) => `${t}=${n ?? '<default>'}`).join(', ');

function SetQuota(props: { path: string; from?: Quota; onClose: () => void; onDone: () => void }) {
  const first = Object.entries(props.from?.entity ?? { user: '' })[0];
  const [type, setType] = createSignal(first[0]);
  const [name, setName] = createSignal(first[1] ?? '');
  const [values, setValues] = createSignal<Record<string, string>>(Object.fromEntries(KEYS.map((k) => [k, String(props.from?.values[k] ?? '')])));
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    // Empty removes a quota that was set, and leaves alone one that was not.
    const changed = KEYS.filter((k) => values()[k] !== String(props.from?.values[k] ?? ''));
    const body = { entity: props.from?.entity ?? { [type()]: name().trim() || null }, values: Object.fromEntries(changed.map((k) => [k, values()[k] === '' ? null : Number(values()[k])])) };
    if (await task.run(() => post(props.path, body))) props.onDone();
  };
  return (
    <Drawer title={props.from ? 'Edit quota' : 'Set quota'} onClose={props.onClose}>
      <form onSubmit={submit}>
        <Show when={!props.from} fallback={<div class="notice mono">{entity(props.from!)}</div>}>
          <Field label="Entity type">
            <select value={type()} onChange={(e) => setType(e.currentTarget.value)}>
              <For each={['user', 'client-id', 'ip']}>{(t) => <option value={t}>{t}</option>}</For>
            </select>
          </Field>
          <Field label="Entity name" hint="Empty for the default entity of this type"><input type="text" class="mono" autofocus value={name()} onInput={(e) => setName(e.currentTarget.value)} /></Field>
        </Show>
        <For each={KEYS}>
          {(k) => (
            <Field label={k} hint={k === 'connection_creation_rate' ? 'Only for ip entities' : undefined}>
              <input type="number" min="0" step="any" placeholder="Not set" value={values()[k]} onInput={(e) => setValues({ ...values(), [k]: e.currentTarget.value })} />
            </Field>
          )}
        </For>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Save</button></div>
      </form>
    </Drawer>
  );
}

export function Quotas() {
  const params = useParams();
  const path = () => `/clusters/${enc(params.c!)}/quotas`;
  const [version, reload] = useReload();
  const quotas = createMemo(() => (version(), get<Quota[]>(path())));
  const [editing, setEditing] = createSignal<Quota | true>();
  return (
    <Page crumbs={params.c} title="Quotas" actions={<button class="primary" onClick={() => setEditing(true)}>Set quota</button>}>
      <Show when={editing()}>
        {(q) => <SetQuota path={path()} from={q() === true ? undefined : (q() as Quota)} onClose={() => setEditing(undefined)} onDone={() => (setEditing(undefined), reload())} />}
      </Show>
      <Load>
        <Show when={quotas().length} fallback={<Empty>No client quotas are set.</Empty>}>
          <table>
            <thead><tr><th>Entity</th><For each={KEYS}>{(k) => <th class="num">{k}</th>}</For><th /></tr></thead>
            <tbody>
              <For each={quotas()}>
                {(q) => (
                  <tr>
                    <td class="mono">{entity(q)}</td>
                    <For each={KEYS}>{(k) => <td class="num">{num(q.values[k])}</td>}</For>
                    <td><button onClick={() => setEditing(q)}>Edit</button></td>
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
