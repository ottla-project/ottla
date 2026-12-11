import { createMemo, createSignal, For, Show } from 'solid-js';
import type { ConfigEntry } from './api';
import { Empty, Load, Mark, Notice, unitHint, useReload, useTask } from './ui';

type Changes = Record<string, string | null>;

function Row(props: { e: ConfigEntry; save: (changes: Changes) => Promise<unknown>; editable: boolean; onChange: () => void }) {
  const [draft, setDraft] = createSignal<string>();
  const task = useTask();
  const save = async (value: string | null) => {
    if (await task.run(() => props.save({ [props.e.name]: value }))) {
      setDraft(undefined);
      props.onChange();
    }
  };
  return (
    <tr>
      <td class="mono" title={props.e.doc?.replace(/<[^>]+>/g, '') ?? ''}>
        {/* A long name wraps at its dots, leaving the value its room. */}
        <For each={props.e.name.split('.')}>{(part, i) => <>{i() ? <>.<wbr /></> : ''}{part}</>}</For>
      </td>
      <td class="mono" style={{ 'word-break': 'break-all' }}>
        <Show when={draft() !== undefined} fallback={props.e.sensitive ? <span class="meta">hidden</span> : <>{props.e.value ?? <span class="meta">null</span>} <span class="meta">{unitHint(props.e.name, props.e.value)}</span></>}>
          <form class="row" style={{ margin: 0 }} onSubmit={(e) => (e.preventDefault(), save(draft()!))}>
            <input type="text" class="mono grow" aria-label={props.e.name} autofocus value={draft()} onInput={(e) => setDraft(e.currentTarget.value)} />
            <button type="submit" class="primary" disabled={task.busy()}>Save</button>
            <button type="button" onClick={() => setDraft(undefined)}>Cancel</button>
          </form>
          <Notice error={task.error()} />
        </Show>
      </td>
      <td><Mark status={props.e.isDefault ? 'neutral' : 'running'}>{props.e.source}</Mark></td>
      <td style={{ 'white-space': 'nowrap' }}>
        <Show when={props.editable && !props.e.readOnly && draft() === undefined}>
          <button onClick={() => setDraft(props.e.value ?? '')}>Edit</button>{' '}
          <Show when={!props.e.isDefault}><button disabled={task.busy()} onClick={() => save(null)}>Reset</button></Show>
        </Show>
      </td>
    </tr>
  );
}

/** Config entries of a topic, broker or group, edited one entry at a time. */
export function ConfigTable(props: { load: () => Promise<ConfigEntry[]>; save: (changes: Changes) => Promise<unknown>; editable?: boolean }) {
  const [version, reload] = useReload();
  const entries = createMemo(() => (version(), props.load()));
  const [q, setQ] = createSignal('');
  const [changed, setChanged] = createSignal(false);
  const shown = () => entries().filter((e) => e.name.includes(q().toLowerCase()) && (!changed() || !e.isDefault));
  return (
    <>
      <div class="row">
        <input type="search" placeholder="Search name" aria-label="Search name" style={{ width: '260px' }} value={q()} onInput={(e) => setQ(e.currentTarget.value)} />
        <label class="check"><input type="checkbox" checked={changed()} onChange={(e) => setChanged(e.currentTarget.checked)} />Only overridden</label>
      </div>
      <Load>
        <Show when={shown().length} fallback={<Empty>No entries match.</Empty>}>
          <table>
            <thead><tr><th style={{ width: '36%' }}>Name</th><th>Value</th><th style={{ width: '1%' }}>Source</th><th style={{ width: '1%' }} /></tr></thead>
            <tbody><For each={shown()}>{(e) => <Row e={e} save={props.save} editable={props.editable ?? true} onChange={reload} />}</For></tbody>
          </table>
        </Show>
      </Load>
    </>
  );
}
