import { useLinkState, useLocation, useNavigate, useParams } from '@solidjs/router';
import type { JSX } from '@solidjs/web';
import { createEffect, createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';

/** Anchor with an `active` class; `end` limits it to the exact path. */
export function Link(props: { href: string; end?: boolean; children: JSX.Element }) {
  const link = useLinkState(() => props.href, { end: props.end });
  return <a href={props.href} class={{ active: link.active() }}>{props.children}</a>;
}

export function Page(props: { crumbs?: JSX.Element; title: string | undefined; actions?: JSX.Element; children: JSX.Element }) {
  const params = useParams();
  // The tab and history entry read "<page> · <cluster> | ottla".
  createEffect(() => [props.title, params.c].filter(Boolean).join(' · '), (t) => void (document.title = t ? t + ' | ottla' : 'ottla'));
  return (
    <>
      <div class="head">
        <div>
          <div class="crumbs">{props.crumbs}</div>
          <h1>{props.title}</h1>
        </div>
        <div>{props.actions}</div>
      </div>
      {props.children}
    </>
  );
}

/** Boundary for async reads below it: loading line first, error notice on failure. */
export function Load(props: { children: JSX.Element }) {
  return (
    <Errored fallback={(err) => <div class="notice danger" role="alert">{String((err() as Error)?.message ?? err())}</div>}>
      <Loading fallback={<div class="meta">Loading…</div>}>{props.children}</Loading>
    </Errored>
  );
}

/** A detail page for something that may not exist: until `ready` resolves, and when it fails, only the title and the message show. */
export function Found(props: { crumbs: JSX.Element; title: string | undefined; ready: () => unknown; children: JSX.Element }) {
  const bare = (body: JSX.Element) => <Page crumbs={props.crumbs} title={props.title}>{body}</Page>;
  return (
    <Errored fallback={(err) => bare(<div class="notice danger" role="alert">{String((err() as Error)?.message ?? err())}</div>)}>
      <Loading fallback={bare(<div class="meta">Loading…</div>)}>
        <Show when={props.ready()}>{props.children}</Show>
      </Loading>
    </Errored>
  );
}

export function Tabs(props: { base: string; items: [path: string, label: string][] }) {
  return (
    <div class="tabs">
      <For each={props.items}>{([path, label]) => <Link href={props.base + (path && '/' + path)} end>{label}</Link>}</For>
    </div>
  );
}

export function Stat(props: { label: string; title?: string; value: JSX.Element }) {
  return (
    <div class="stat" title={props.title}>
      <div class="meta">{props.label}</div>
      <div class="v">{props.value}</div>
    </div>
  );
}

export type Status = 'running' | 'success' | 'warning' | 'danger' | 'neutral';
export function Mark(props: { status?: Status; children: JSX.Element }) {
  return <span class={['mark', props.status]}>{props.children}</span>;
}

/** Key handler for a row that opens on click: Enter and Space do the same, from the row itself only. */
/** The first cell of a row that opens a detail row: a button, which can say whether it is open (a row cannot). */
export function Disclose(props: { open: boolean; onToggle: () => void }) {
  return (
    <td class="disclose">
      <button class="icon" aria-expanded={props.open ? 'true' : 'false'} aria-label="Details" onClick={(e) => (e.stopPropagation(), props.onToggle())}>{props.open ? '▾' : '▸'}</button>
    </td>
  );
}

/** The header cell over [`Disclose`]. */
export const DiscloseHead = () => <th class="disclose"><span class="sr-only">Details</span></th>;


export function Empty(props: { children: JSX.Element }) {
  return <div class="empty">{props.children}</div>;
}

export const num = (n: number | null | undefined) => (n == null ? '–' : n.toLocaleString('en-US'));

/** Times read as ISO 8601 in UTC: `2026-12-04T12:41:48.643Z`. */
export const time = (ms: number) => new Date(ms).toISOString();

/** The instant a `datetime-local` value names, taken as UTC like every time shown; NaN when it is empty. */
export const instant = (wall: string) => (wall ? new Date(wall + 'Z').getTime() : NaN);

/** Side panel for a short task that should not leave the list behind it. */
export function Drawer(props: { title: string; onClose: () => void; children: JSX.Element }) {
  return (
    <div class="scrim" onClick={(e) => e.target === e.currentTarget && props.onClose()} onKeyDown={(e) => e.key === 'Escape' && props.onClose()}>
      <aside class="drawer" role="dialog" aria-label={props.title}>
        <div class="head">
          <h2>{props.title}</h2>
          <button type="button" onClick={props.onClose}>Close</button>
        </div>
        {props.children}
      </aside>
    </div>
  );
}

export function Field(props: { label: string; hint?: string; children: JSX.Element }) {
  return (
    <label class="field">
      <span>{props.label}</span>
      {props.children}
      <Show when={props.hint}><span class="meta">{props.hint}</span></Show>
    </label>
  );
}

/** Runs `run`, tracking whether it is in flight and what it failed with. */
export function useTask() {
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal<string>();
  const run = async (f: () => Promise<unknown>) => {
    setBusy(true);
    setError(undefined);
    try {
      await f();
      return true;
    } catch (e) {
      setError(String((e as Error)?.message ?? e));
      return false;
    } finally {
      setBusy(false);
    }
  };
  return { busy, error, run };
}

/** Confirmation for a destructive action; with `expect`, the name must be typed first. */
export function Confirm(props: { title: string; children?: JSX.Element; expect?: string; action: string; onConfirm: () => Promise<unknown>; onClose: () => void }) {
  const [typed, setTyped] = createSignal('');
  const task = useTask();
  const go = async (e: Event) => {
    e.preventDefault();
    if (await task.run(props.onConfirm)) props.onClose();
  };
  return (
    <div class="scrim center" onClick={(e) => e.target === e.currentTarget && props.onClose()} onKeyDown={(e) => e.key === 'Escape' && props.onClose()}>
      <form class="dialog" role="alertdialog" aria-label={props.title} onSubmit={go}>
        <h2>{props.title}</h2>
        {props.children}
        <Show when={props.expect}>
          <Field label={`Type ${props.expect} to confirm`}>
            <input type="text" class="mono" autofocus value={typed()} onInput={(e) => setTyped(e.currentTarget.value)} />
          </Field>
        </Show>
        <Show when={task.error()}><div class="notice danger" role="alert">{task.error()}</div></Show>
        <div class="row end">
          <button type="button" onClick={props.onClose}>Cancel</button>
          <button type="submit" class="danger" disabled={task.busy() || (!!props.expect && typed() !== props.expect)}>{props.action}</button>
        </div>
      </form>
    </div>
  );
}

/** List state kept in the URL, so a filtered view can be shared; `undefined` drops a parameter. */
export function useSearch() {
  const loc = useLocation();
  const nav = useNavigate();
  const sp = createMemo(() => new URLSearchParams(loc.search));
  const set = (patch: Record<string, string | undefined>) => {
    const next = new URLSearchParams(loc.search);
    for (const [k, v] of Object.entries(patch)) v === undefined ? next.delete(k) : next.set(k, v);
    nav(loc.pathname + (next.size ? '?' + next : ''), { replace: true, scroll: false });
  };
  return [sp, set] as const;
}

/** Position in a paged list, and the buttons that move it. */
export function Pager(props: { page: number; size: number; shown: number; total: number; onPage: (page: number) => void }) {
  return (
    <div class="row end">
      <span class="meta">{num(props.page * props.size + 1)}–{num(props.page * props.size + props.shown)} / {num(props.total)}</span>
      <button disabled={props.page === 0} onClick={() => props.onPage(props.page - 1)}>Previous</button>
      <button disabled={(props.page + 1) * props.size >= props.total} onClick={() => props.onPage(props.page + 1)}>Next</button>
    </div>
  );
}

/** A counter for async reads to depend on, and the function that makes them run again. */
export function useReload() {
  const [version, set] = createSignal(0);
  return [() => version() + tick(), () => set((n) => n + 1)] as const;
}

// Auto refresh: one timer for the page, which every `useReload` follows. It rests while the tab is hidden.
const [tick, setTick] = createSignal(0);
const [every, setEvery] = createSignal(Number(localStorage.getItem('refresh') ?? 0));
let timer: ReturnType<typeof setInterval> | undefined;
const arm = (ms: number) => {
  clearInterval(timer);
  timer = ms ? setInterval(() => document.visibilityState === 'visible' && setTick((n) => n + 1), ms) : undefined;
};
arm(every());
/** Milliseconds between automatic reloads; 0 when off. */
export const refreshEvery = every;
export function setRefreshEvery(ms: number) {
  localStorage.setItem('refresh', String(ms));
  setEvery(ms);
  arm(ms);
}

export function bytes(n: number | null | undefined) {
  if (n == null) return '–';
  const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < units.length - 1) (v /= 1024), i++;
  return (i ? v.toFixed(1) : String(v)) + ' ' + units[i];
}

/** A span of milliseconds in its two largest units. */
export function duration(ms: number) {
  const parts: string[] = [];
  for (const [size, unit] of [[86_400_000, 'd'], [3_600_000, 'h'], [60_000, 'min'], [1000, 's'], [1, 'ms']] as const) {
    const n = Math.floor(ms / size);
    if (n) parts.push(n + ' ' + unit);
    ms %= size;
  }
  return (parts.length > 2 ? '≈ ' : '') + (parts.slice(0, 2).join(' ') || '0 ms');
}

/** Per unit a config name can end with: its length in ms, and the count from which a larger unit reads better. */
const TIME: Record<string, [ms: number, from: number]> = { ms: [1, 1000], seconds: [1000, 60], minutes: [60_000, 60], hours: [3_600_000, 24] };

/** What a Kafka config value means in readable units, going by the unit its name ends with. */
export function unitHint(name: string, value: string | null | undefined) {
  if (!value || !/^-?\d+$/.test(value)) return;
  // Long.MAX_VALUE, and -1 on the retention limits, stand for "never".
  if (value === '9223372036854775807' || (value === '-1' && name.includes('retention'))) return 'no limit';
  const n = Number(value);
  const unit = name.slice(name.lastIndexOf('.') + 1);
  if (n < 0 || !Number.isSafeInteger(n)) return;
  if (unit in TIME) return n >= TIME[unit][1] ? duration(n * TIME[unit][0]) : undefined;
  if (unit === 'bytes' && n >= 1024) return bytes(n);
}

/** What the server finds wrong with an input, asked once `key()` has stood still for a moment; nothing is asked while it is undefined. */
export function useVerdict(key: () => string | undefined, check: () => Promise<{ error?: string | null }>) {
  const [error, setError] = createSignal<string>();
  createEffect(key, (k) => {
    setError(undefined);
    if (k === undefined) return;
    let live = true;
    const timer = setTimeout(() => check().then((v) => live && setError(v.error ?? undefined), () => {}), 400);
    return () => {
      live = false;
      clearTimeout(timer);
    };
  });
  return error;
}

/** A button that opens a list of less common actions. */
export function Menu(props: { label: string; children: JSX.Element }) {
  return (
    <details class="menu">
      <summary class="btn">{props.label}</summary>
      <div onClick={(e) => e.target instanceof HTMLButtonElement && e.currentTarget.parentElement!.removeAttribute('open')}>{props.children}</div>
    </details>
  );
}

type Cell = string | number | boolean | null | undefined;

/** Downloads rows as `<name>.csv`. Text a spreadsheet would run as a formula gets a leading quote. */
export function saveCsv(name: string, head: string[], rows: Cell[][]) {
  const cell = (v: Cell) => {
    const s = typeof v === 'string' && /^[=+\-@\t\r]/.test(v) ? "'" + v : String(v ?? '');
    return /[",\r\n]/.test(s) ? '"' + s.replaceAll('"', '""') + '"' : s;
  };
  saveFile(name + '.csv', [head, ...rows].map((r) => r.map(cell).join(',') + '\r\n').join(''), 'text/csv');
}

export function saveFile(name: string, text: string, type: string) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
  URL.revokeObjectURL(a.href);
}

/** A record as a JSON document: the key and value as JSON where they parse, as text where they do not. */
export function recordJson(topic: string, m: { partition: number; offset: number; timestamp: number; key: string | null; value: string | null; headers: { key: string; value: string | null }[] }) {
  const parsed = (s: string | null) => {
    try {
      return s == null ? null : JSON.parse(s);
    } catch {
      return s;
    }
  };
  return { topic, partition: m.partition, offset: m.offset, timestamp: m.timestamp, key: parsed(m.key), value: parsed(m.value), headers: m.headers };
}

export function Notice(props: { error?: string }) {
  return <Show when={props.error}><div class="notice danger" role="alert">{props.error}</div></Show>;
}
