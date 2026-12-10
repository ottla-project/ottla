import { useLocation, useNavigate, useParams } from '@solidjs/router';
import { BASE } from '../base';
import { createEffect, createMemo, createSignal, flush, For, onSettled, Show } from 'solid-js';
import { type ActiveProducer, type ClusterRef, del, enc, get, type Message, type MessagesDone, post, type Topic as Data, type TopicConnector, type TopicGroup } from '../api';
import type { SqlResult, TopicMeta } from '../api.gen';
import { Markdown } from '../markdown';
import { ResourceAcls } from './acls';
import { PlanDrawer } from './plan';
import { CodeInput, Json, jsonProblem } from '../code';import { ConfigTable } from '../config';
import { SeriesChart } from '../chart';
import { bytes, Confirm, Drawer, Empty, Field, Found, instant, Load, Mark, Menu, Notice, num, Disclose, DiscloseHead, Page, recordJson, saveCsv, saveFile, Stat, Tabs, time, useReload, useTask, useVerdict } from '../ui';

/** Why a count from offsets can differ from the records a read returns. */
export const BY_OFFSET = 'End offset minus start offset. Transaction markers and records removed by compaction still count, so reading the topic can return fewer.';

function Partitions(props: { t: Data; path: string }) {
  const sum = (f: (x: Data['partitions'][number]) => number) => props.t.partitions.reduce((a, x) => a + f(x), 0);
  return (
    <>
      <div class="stats">
        <Stat label="Partitions" value={num(props.t.partitions.length)} />
        <Stat label="Replication" value={props.t.partitions[0]?.replicas.length ?? 0} />
        <Stat label="Out of sync" value={num(sum((x) => x.replicas.length - x.isr.length))} />
        <Stat label="Messages (by offset)" title={BY_OFFSET} value={num(sum((x) => (x.endOffset ?? 0) - (x.startOffset ?? 0)))} />
      </div>
      <SeriesChart path={props.path + '/history'} title="Messages in per second" unit="/s" rate />
      <table>
        <thead>
          <tr><th class="num">Partition</th><th class="num">Leader</th><th>Replicas</th><th>ISR</th><th class="num">Start offset</th><th class="num">End offset</th><th class="num" title={BY_OFFSET}>Messages</th></tr>
        </thead>
        <tbody>
          <For each={props.t.partitions}>
            {(x) => (
              <tr>
                <td class="num">{x.id}</td>
                <td class="num">{x.leader ?? <Mark status="danger">Offline</Mark>}</td>
                <td class="mono">{x.replicas.join(', ')}</td>
                <td class="mono">{x.isr.join(', ')}</td>
                <td class="num">{num(x.startOffset)}</td>
                <td class="num">{num(x.endOffset)}</td>
                <td class="num">{x.endOffset != null && x.startOffset != null ? num(x.endOffset - x.startOffset) : '–'}</td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </>
  );
}

/** The list carries previews; a cut record is fetched whole when its row opens. */
function Detail(props: { c: string; topic: string; m: Message; serde: Record<string, string | boolean | undefined>; onAgain: (m: Message) => void }) {
  const full = createMemo(() =>
    props.m.truncated ? get<Message>(`/clusters/${enc(props.c)}/topics/${enc(props.topic)}/messages/${props.m.partition}/${props.m.offset}`, props.serde) : props.m,
  );
  const json = () => JSON.stringify(recordJson(props.topic, full()), null, 2);
  const [copied, setCopied] = createSignal('');
  const copy = (what: string, text: string | null) => navigator.clipboard.writeText(text ?? '').then(() => setCopied(what));
  return (
    <>
      <div class="row">
        <button onClick={() => copy('Value', full().value)}>Copy value</button>
        <button onClick={() => copy('Key', full().key)}>Copy key</button>
        <button onClick={() => copy('Record', json())}>Copy as JSON</button>
        <button onClick={() => saveFile(`${props.topic}-${full().partition}-${full().offset}.json`, json(), 'application/json')}>Save JSON</button>
        <button onClick={() => props.onAgain(full())}>Produce again…</button>
        <Show when={copied()}><span class="meta" role="status">{copied()} copied.</span></Show>
      </div>
      <Show when={full().fallback}><div class="meta">Key or value does not fit the selected serde; shown as text.</div></Show>
      <div class="meta">Value · {num(full().valueSize)} B</div>
      <Json text={full().value} />
      <div class="meta">Key · {num(full().keySize)} B</div>
      <Json text={full().key} />
      <Show when={full().headers.length}>
        <div class="meta">Headers · {full().headers.length}</div>
        <pre>{full().headers.map((h) => h.key + ': ' + (h.value ?? 'null')).join('\n')}</pre>
      </Show>
    </>
  );
}

/** A payload for a serde that encodes from JSON has to parse; any other is colored as JSON once it starts like an object or an array. */
const payload = (serde: string, text: string) =>
  serde === 'schema-registry' || serde === 'protobuf-file' ? { lang: 'json' as const, problem: jsonProblem(text) } : { lang: /^\s*[{[]/.test(text) ? ('json' as const) : undefined };

type Mode = 'backward' | 'forward' | 'tailing';
type SeekBy = '' | 'offset' | 'timestamp';
/** Empty is the default, string. */
const SERDES = [['', 'String'], ['base64', 'Base64'], ['hex', 'Hex'], ['int32', 'Int32'], ['int64', 'Int64'], ['uint32', 'UInt32'], ['uint64', 'UInt64'], ['uuid', 'UUID'], ['cbor', 'CBOR'], ['smile', 'Smile'], ['xml', 'XML'], ['avro-embedded', 'Avro (embedded)'], ['consumer-offsets', '__consumer_offsets'], ['transaction-state', '__transaction_state'], ['share-group-state', '__share_group_state'], ['msgpack', 'MessagePack'], ['protobuf-raw', 'Protobuf (raw)'], ['mm2-heartbeat', 'MM2 Heartbeat'], ['mm2-checkpoint', 'MM2 Checkpoint'], ['mm2-offset-sync', 'MM2 OffsetSync'], ['schema-registry', 'Schema Registry'], ['protobuf-file', 'Protobuf (files)'], ['wasm', 'WASM plugin']];
/** The serdes that can also write. */
const WRITABLE = [...SERDES.slice(0, 8), ['cbor', 'CBOR (JSON in)'], ['smile', 'Smile (JSON in)'], ['xml', 'XML'], ['schema-registry', 'Schema Registry (JSON in, latest schema)'], ['protobuf-file', 'Protobuf (files, JSON in)'], ['wasm', 'WASM plugin (if it encodes)']];
/** A JSON path into a record's value, or nothing when the value is not JSON or has no such field. */
const parsedValues = new WeakMap<Message, unknown>();
function pluck(m: Message, path: string) {
  if (!parsedValues.has(m)) {
    let v: unknown;
    try {
      v = JSON.parse(m.value ?? '');
    } catch {
      // Not JSON, or a preview that was cut.
    }
    parsedValues.set(m, v);
  }
  let v = parsedValues.get(m) as any;
  for (const k of path.split('.')) v = v?.[k];
  return v === undefined ? '' : typeof v === 'object' ? JSON.stringify(v) : String(v);
}

/** How the string and hex serdes read: sent with every read when not the defaults. */
type Tuning = { encoding?: string; hexUpper?: boolean; hexSep?: string };
/** What a new record starts from when it repeats one that was read. */
type Again = { partition: number; key: string | null; value: string | null; headers: string; keySerde: string; valueSerde: string };

type Produced = { partition: number; offset: number; timestamp: number };

function Produce(props: { c: string; t: Data; init?: Again; tuning: Tuning; onClose: () => void; onDone: () => void }) {
  const i = props.init;
  const [partition, setPartition] = createSignal(i ? String(i.partition) : '');
  const [keySerde, setKeySerde] = createSignal(i?.keySerde ?? '');
  const [valueSerde, setValueSerde] = createSignal(i?.valueSerde ?? '');
  const [key, setKey] = createSignal(i?.key ?? '');
  const [value, setValue] = createSignal(i?.value ?? '');
  const [noKey, setNoKey] = createSignal(i ? i.key == null : true);
  const [tombstone, setTombstone] = createSignal(i ? i.value == null : false);
  const [headers, setHeaders] = createSignal(i?.headers ?? '');
  const [keep, setKeep] = createSignal(false);
  const [last, setLast] = createSignal<Produced>();
  const task = useTask();

  const submit = async (e: Event) => {
    e.preventDefault();
    const ok = await task.run(async () => {
      const hs = headers().split('\n').filter((l) => l.trim()).map((l) => {
        const i = l.indexOf(':');
        if (i < 1) throw new Error(`Header line needs "name: value": ${l}`);
        return { key: l.slice(0, i).trim(), value: l.slice(i + 1).trim() };
      });
      const body = {
        partition: partition() === '' ? undefined : Number(partition()),
        key: noKey() ? null : key(),
        value: tombstone() ? null : value(),
        headers: hs,
        keySerde: keySerde() || undefined,
        valueSerde: valueSerde() || undefined,
        encoding: props.tuning.encoding,
        hexSep: props.tuning.hexSep,
      };
      setLast(await post<Produced>(`/clusters/${enc(props.c)}/topics/${enc(props.t.name)}/messages`, body));
    });
    if (!ok) return;
    props.onDone();
    if (!keep()) props.onClose();
  };

  return (
    <Drawer title="Produce message" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Show when={props.init}><div class="notice">Filled from the record at partition {props.init!.partition}. It is written as a new record.</div></Show>
        <Field label="Partition">
          <select value={partition()} onChange={(e) => setPartition(e.currentTarget.value)}>
            <option value="">By key (partitioner)</option>
            <For each={props.t.partitions}>{(x) => <option value={String(x.id)}>Partition {x.id}</option>}</For>
          </select>
        </Field>
        <Field label="Key">
          <div class="row" style={{ margin: 0 }}>
            <select aria-label="Key serde" style={{ width: 'auto' }} value={keySerde()} onChange={(e) => setKeySerde(e.currentTarget.value)}>
              <For each={WRITABLE}>{([v, label]) => <option value={v}>{label}</option>}</For>
            </select>
            <label class="check"><input type="checkbox" checked={noKey()} onChange={(e) => setNoKey(e.currentTarget.checked)} />No key</label>
          </div>
          <Show when={!noKey()}><CodeInput label="Key" {...payload(keySerde(), key())} rows={2} value={key()} onInput={setKey} /></Show>
        </Field>
        <Field label="Value">
          <div class="row" style={{ margin: 0 }}>
            <select aria-label="Value serde" style={{ width: 'auto' }} value={valueSerde()} onChange={(e) => setValueSerde(e.currentTarget.value)}>
              <For each={WRITABLE}>{([v, label]) => <option value={v}>{label}</option>}</For>
            </select>
            <label class="check"><input type="checkbox" checked={tombstone()} onChange={(e) => setTombstone(e.currentTarget.checked)} />Tombstone (null)</label>
          </div>
          <Show when={!tombstone()}><CodeInput label="Value" {...payload(valueSerde(), value())} rows={10} value={value()} onInput={setValue} /></Show>
        </Field>
        <Field label="Headers" hint="One per line: name: value">
          <textarea rows="3" value={headers()} onInput={(e) => setHeaders(e.currentTarget.value)} />
        </Field>
        <Show when={task.error()}><div class="notice danger" role="alert">{task.error()}</div></Show>
        <Show when={last()}>{(p) => <div class="notice">Written to partition {p().partition} at offset {num(p().offset)}.</div>}</Show>
        <div class="row end">
          <label class="check"><input type="checkbox" checked={keep()} onChange={(e) => setKeep(e.currentTarget.checked)} />Keep open</label>
          <button type="submit" class="primary" disabled={task.busy()}>Produce</button>
        </div>
      </form>
    </Drawer>
  );
}

/** Kept in this browser. */
function stored<T>(key: string, initial: T) {
  let saved = initial;
  try {
    saved = JSON.parse(localStorage.getItem(key) ?? 'null') ?? initial;
  } catch {
    // Unreadable storage only costs the saved value.
  }
  const [box, set] = createSignal({ v: saved });
  return [() => box().v, (v: T) => (localStorage.setItem(key, JSON.stringify(v)), set({ v }))] as const;
}

const COLUMNS = ['Partition', 'Offset', 'Timestamp', 'Key', 'Value', 'Headers'] as const;
/** Clipped cells take their width from the header. */
const WIDTH: Record<string, string> = { Key: '18%', Value: '48%', Headers: '18%' };
type Column = (typeof COLUMNS)[number];
type SavedFilter = { name: string; filter: string };

/** Live tail keeps only the newest rows so a busy topic cannot grow the page without bound. */
const LIVE_CAP = 1000;
/** Rows kept rendered beyond each edge of the viewport. */
const OVERSCAN = 20;

/**
 * Virtual scroll for a table body of equal-height rows, one of which (`openAt`, or -1) may have a
 * detail row under it: only the rows near the viewport of the page's scroller are rendered, and
 * `top` and `bottom` are the heights of what is left out.
 */
function useWindow(count: () => number, openAt: () => number) {
  const same = (a: Win, b: Win) => a.start === b.start && a.end === b.end && a.top === b.top && a.bottom === b.bottom;
  type Win = { start: number; end: number; top: number; bottom: number };
  const [win, setWin] = createSignal<Win>({ start: 0, end: OVERSCAN * 3, top: 0, bottom: 0 }, { equals: same });
  let body: HTMLElement | undefined;
  let row = 29;
  let detail = 0;
  const measure = () => {
    const scroller = body?.closest<HTMLElement>('.work');
    if (!body || !scroller) return;
    const n = count();
    const o = openAt();
    row = body.querySelector('tr.clickable')?.getBoundingClientRect().height || row;
    // Kept while the open row is scrolled out, so the spacers still hold its place.
    detail = o < 0 ? 0 : (body.querySelector('tr.detail')?.getBoundingClientRect().height ?? detail);
    const under = (o + 1) * row;
    const at = (y: number) => Math.floor((o >= 0 && y > under ? Math.max(y - detail, under) : y) / row);
    const y = scroller.getBoundingClientRect().top - body.getBoundingClientRect().top;
    const start = Math.max(0, Math.min(n, at(y)) - OVERSCAN);
    const end = Math.max(start, Math.min(n, at(y + scroller.clientHeight) + 1 + OVERSCAN));
    setWin({ start, end, top: start * row + (o >= 0 && o < start ? detail : 0), bottom: (n - end) * row + (o >= end ? detail : 0) });
  };
  // The table resizes when rows arrive or a detail opens, which is when the window has to move too.
  const sizes = new ResizeObserver(measure);
  const ref = (el: HTMLElement) => {
    body = el;
    sizes.disconnect();
    if (el.parentElement) sizes.observe(el.parentElement);
  };
  onSettled(() => {
    // Scroll events do not bubble; capturing sees the scroller's.
    document.addEventListener('scroll', measure, { capture: true, passive: true });
    window.addEventListener('resize', measure);
    return () => {
      sizes.disconnect();
      document.removeEventListener('scroll', measure, { capture: true });
      window.removeEventListener('resize', measure);
    };
  });
  return { win, ref };
}

function Messages(props: { c: string; t: Data }) {
  const loc = useLocation();
  const nav = useNavigate();
  // Query state lives in the URL so a view can be shared.
  const init = new URLSearchParams(loc.search);
  const [mode, setMode] = createSignal<Mode>((init.get('mode') as Mode) ?? 'backward');
  const [partition, setPartition] = createSignal(init.get('partition') ?? '');
  const [limit, setLimit] = createSignal(Number(init.get('limit') ?? 100));
  const [seekBy, setSeekBy] = createSignal<SeekBy>(init.has('offset') ? 'offset' : init.has('ts') ? 'timestamp' : '');
  const [at, setAt] = createSignal(init.get('offset') ?? init.get('ts') ?? '');
  const [untilBy, setUntilBy] = createSignal<SeekBy>(init.has('toOffset') ? 'offset' : init.has('toTs') ? 'timestamp' : '');
  const [until, setUntil] = createSignal(init.get('toOffset') ?? init.get('toTs') ?? '');
  const [keySerde, setKeySerde] = createSignal(init.get('keySerde') ?? '');
  // Plain text to look for in the key or value; a shorthand for the CEL it becomes.
  const [text, setText] = createSignal(init.get('q') ?? '');
  const [saved, setSaved] = stored<SavedFilter[]>('ottla.filters', []);
  const [columns, setColumns] = stored<Column[]>('ottla.columns', ['Partition', 'Offset', 'Timestamp', 'Key', 'Value']);
  const shows = (c: Column) => columns().includes(c);
  const [valueSerde, setValueSerde] = createSignal(init.get('valueSerde') ?? '');
  const [filter, setFilter] = createSignal(init.get('filter') ?? '');
  const [tuning, setTuning] = createSignal<Tuning>({ encoding: init.get('encoding') ?? undefined, hexUpper: init.has('hexUpper') || undefined, hexSep: init.get('hexSep') ?? undefined });
  // Value fields shown as columns of their own, e.g. `user.id, amount`.
  const [projection, setProjection] = createSignal(init.get('fields') ?? '');
  const fields = () => projection().split(',').map((f) => f.trim()).filter(Boolean);
  const [again, setAgain] = createSignal<Again>();
  const [copying, setCopying] = createSignal(false);
  const writable = (serde: string) => (WRITABLE.some(([v]) => v === serde) ? serde : '');
  const serde = () => ({ keySerde: keySerde(), valueSerde: valueSerde(), ...tuning() });
  /** The CEL the text box and the filter box make together. */
  const cel = () => {
    const needle = JSON.stringify(text().trim());
    return [text().trim() && `(keyText.contains(${needle}) || valueText.contains(${needle}))`, filter().trim() && `(${filter()})`].filter(Boolean).join(' && ');
  };
  // A filter the server cannot compile holds Run back, with the compiler's message.
  let filterInput!: HTMLInputElement;
  const badFilter = useVerdict(() => filter().trim() || undefined, () => post('/filter/check', { filter: filter() }));
  createEffect(badFilter, (m) => void filterInput?.setCustomValidity(m ?? ''));

  const [rows, setRows] = createSignal<Message[]>([]);
  const [streaming, setStreaming] = createSignal(false);
  const [done, setDone] = createSignal<MessagesDone>();
  const [error, setError] = createSignal<string>();
  const [bytes, setBytes] = createSignal(0);
  const [elapsed, setElapsed] = createSignal(0);
  // Records read across the pages loaded so far; differs from the row count under a filter.
  const [scanned, setScanned] = createSignal(0);
  const [open, setOpen] = createSignal<string>();
  const [producing, setProducing] = createSignal(false);
  // The last query run, for exporting the same view.
  const [exportQs, setExportQs] = createSignal('');

  let es: EventSource | undefined;
  let buf: Message[] = [];
  let frame = 0;
  let started = 0;
  let scannedBefore = 0;
  // Rows land once per frame; one state write per record would re-render the table each time.
  const drain = () => {
    frame = 0;
    const b = buf;
    buf = [];
    setBytes((n) => n + b.reduce((a, m) => a + m.keySize + m.valueSize, 0));
    setRows((r) => (mode() === 'tailing' ? [...b.reverse(), ...r].slice(0, LIVE_CAP) : [...r, ...b]));
  };
  const stop = () => {
    if (!es) return;
    es.close();
    es = undefined;
    cancelAnimationFrame(frame);
    drain();
    setElapsed(performance.now() - started);
    setStreaming(false);
  };

  const run = (cursor?: MessagesDone['cursor']) => {
    stop();
    if (!cursor) {
      setRows([]);
      setBytes(0);
      setScanned(0);
    }
    scannedBefore = cursor ? scanned() : 0;
    setDone(undefined);
    setError(undefined);

    const point = (by: SeekBy, v: string) => (by && v ? (by === 'offset' ? Number(v) : instant(v)) : NaN);
    const seek = point(seekBy(), at());
    const to = mode() === 'tailing' ? NaN : point(untilBy(), until());
    const qs = new URLSearchParams({ mode: mode(), limit: String(limit()) });
    if (partition()) qs.set('partitions', partition());
    if (cursor) qs.set('cursor', Object.entries(cursor).map(([p, o]) => p + ':' + o).join(','));
    else if (!Number.isNaN(seek)) qs.set(seekBy(), String(seek));
    if (!Number.isNaN(to)) qs.set(untilBy() === 'offset' ? 'toOffset' : 'toTimestamp', String(to));
    if (cel()) qs.set('filter', cel());
    if (keySerde()) qs.set('keySerde', keySerde());
    if (valueSerde()) qs.set('valueSerde', valueSerde());
    for (const [k, v] of Object.entries(tuning())) if (v) qs.set(k, String(v));

    const url = new URLSearchParams();
    if (mode() !== 'backward') url.set('mode', mode());
    if (partition()) url.set('partition', partition());
    if (limit() !== 100) url.set('limit', String(limit()));
    if (!Number.isNaN(seek)) url.set(seekBy() === 'offset' ? 'offset' : 'ts', at());
    if (!Number.isNaN(to)) url.set(untilBy() === 'offset' ? 'toOffset' : 'toTs', until());
    if (filter().trim()) url.set('filter', filter());
    if (text().trim()) url.set('q', text());
    if (keySerde()) url.set('keySerde', keySerde());
    if (valueSerde()) url.set('valueSerde', valueSerde());
    for (const [k, v] of Object.entries(tuning())) if (v) url.set(k, String(v));
    if (fields().length) url.set('fields', projection());
    nav(loc.pathname + (url.size ? '?' + url : ''), { replace: true, scroll: false });

    if (!cursor) {
      const ex = new URLSearchParams(qs);
      ex.delete('limit');
      setExportQs(ex.toString());
    }
    started = performance.now();
    setStreaming(true);
    es = new EventSource(`${BASE}/api/clusters/${enc(props.c)}/topics/${enc(props.t.name)}/messages?${qs}`);
    es.addEventListener('message', (e) => {
      buf.push(JSON.parse(e.data));
      frame ||= requestAnimationFrame(drain);
    });
    es.addEventListener('progress', (e) => setScanned(scannedBefore + JSON.parse(e.data).scanned));
    es.addEventListener('done', (e) => {
      const d: MessagesDone = JSON.parse(e.data);
      setScanned(scannedBefore + d.scanned);
      setDone(d);
      stop();
    });
    // Fires for the server's own error event (has data) and for a dropped connection (has none).
    es.addEventListener('error', (e) => {
      const data = (e as MessageEvent).data;
      setError(data ? JSON.parse(data).error : 'Connection lost.');
      stop();
    });
  };
  // Setters are batched; flush so run() reads the new value.
  const change = (set: () => void) => {
    set();
    flush();
    run();
  };
  onSettled(() => {
    run();
    return stop;
  });

  const id = (m: Message) => m.partition + ':' + m.offset;
  const toggle = (m: Message) => setOpen(open() === id(m) ? undefined : id(m));
  const view = useWindow(() => rows().length, () => (open() ? rows().findIndex((m) => id(m) === open()) : -1));
  const gap = (px: number) => (
    <Show when={px > 0}>
      <tr aria-hidden="true"><td colspan={columns().length + fields().length} style={{ height: px + 'px', padding: 0, border: 0 }} /></tr>
    </Show>
  );
  const save = () => {
    const name = prompt('Name for this filter')?.trim();
    if (name) setSaved([...saved().filter((f) => f.name !== name), { name, filter: filter() }].sort((a, b) => a.name.localeCompare(b.name)));
  };
  const pick = (v: string) => {
    if (v === '+') save();
    else if (v.startsWith('-')) setSaved(saved().filter((f) => f.name !== v.slice(1)));
    else if (v) change(() => setFilter(saved().find((f) => f.name === v)!.filter));
  };

  return (
    <>
      {/* Two rows: where to read and how to decode, then what to keep and how much. */}
      <form class="rows" onSubmit={(e) => (e.preventDefault(), run())}>
        <div class="row">
        <select aria-label="Mode" value={mode()} onChange={(e) => change(() => setMode(e.currentTarget.value as Mode))}>
          <option value="backward">Newest first</option>
          <option value="forward">Oldest first</option>
          <option value="tailing">Live tail</option>
        </select>
        <select aria-label="Partition" value={partition()} onChange={(e) => change(() => setPartition(e.currentTarget.value))}>
          <option value="">All partitions</option>
          <For each={props.t.partitions}>{(x) => <option value={String(x.id)}>Partition {x.id}</option>}</For>
        </select>
        <select aria-label="Seek" value={seekBy()} onChange={(e) => change(() => (setAt(''), setSeekBy(e.currentTarget.value as SeekBy)))}>
          <option value="">{mode() === 'forward' ? 'From start' : 'From end'}</option>
          <option value="offset">From offset</option>
          <option value="timestamp">From time</option>
        </select>
        <Show when={seekBy() === 'offset'}>
          <input type="number" aria-label="Offset" min="0" placeholder="Offset" style={{ width: '120px' }} value={at()} onInput={(e) => setAt(e.currentTarget.value)} />
        </Show>
        <Show when={seekBy() === 'timestamp'}>
          <input type="datetime-local" aria-label="Time" step="1" title="UTC" value={at()} onInput={(e) => setAt(e.currentTarget.value)} />
          <span class="meta">UTC</span>
        </Show>
        <Show when={mode() !== 'tailing'}>
          <select aria-label="Until" value={untilBy()} onChange={(e) => change(() => (setUntil(''), setUntilBy(e.currentTarget.value as SeekBy)))}>
            <option value="">{mode() === 'forward' ? 'To end' : 'To start'}</option>
            <option value="offset">To offset</option>
            <option value="timestamp">To time</option>
          </select>
          <Show when={untilBy() === 'offset'}>
            <input type="number" aria-label="Until offset" min="0" placeholder="Offset" style={{ width: '120px' }} value={until()} onInput={(e) => setUntil(e.currentTarget.value)} />
          </Show>
          <Show when={untilBy() === 'timestamp'}>
            <input type="datetime-local" aria-label="Until time" step="1" title="UTC" value={until()} onInput={(e) => setUntil(e.currentTarget.value)} />
            <span class="meta">UTC</span>
          </Show>
        </Show>
        <select aria-label="Key serde" class="serde" value={keySerde()} onChange={(e) => change(() => setKeySerde(e.currentTarget.value))}>
          <For each={SERDES}>{([v, label]) => <option value={v}>Key: {label}</option>}</For>
        </select>
        <select aria-label="Value serde" class="serde" value={valueSerde()} onChange={(e) => change(() => setValueSerde(e.currentTarget.value))}>
          <For each={SERDES}>{([v, label]) => <option value={v}>Value: {label}</option>}</For>
        </select>
        </div>
        <div class="row">
        <input type="search" aria-label="Contains text" placeholder="Contains text" title="Looks in the key and the value" style={{ width: '160px' }} value={text()} onInput={(e) => setText(e.currentTarget.value)} />
        <input
          type="text"
          class="mono grow"
          aria-label="Filter"
          ref={(e) => (filterInput = e)}
          placeholder={'CEL filter, e.g. value.amount > 1000 && keyText.startsWith("A-")'}
          title="Variables: key, value (parsed JSON or text), keyText, valueText, headers, partition, offset, timestamp"
          style={{ 'min-width': '200px' }}
          value={filter()}
          onInput={(e) => setFilter(e.currentTarget.value)}
        />
        <select aria-label="Saved filters" value="" onChange={(e) => (pick(e.currentTarget.value), (e.currentTarget.value = ''))}>
          <option value="">Saved filters</option>
          <For each={saved()}>{(f) => <option value={f.name} title={f.filter}>{f.name}</option>}</For>
          <Show when={filter().trim()}><option value="+">Save current…</option></Show>
          <For each={saved()}>{(f) => <option value={'-' + f.name}>Delete {f.name}</option>}</For>
        </select>
        <Show when={mode() !== 'tailing'}>
        <select aria-label="Page size" value={String(limit())} onChange={(e) => change(() => setLimit(Number(e.currentTarget.value)))}>
          <For each={[50, 100, 500, 1000]}>{(n) => <option value={String(n)}>{n} per page</option>}</For>
        </select>
        </Show>
        <Show when={streaming()} fallback={<button class="primary" type="submit">Run</button>}>
          <button type="button" onClick={stop}>Stop</button>
        </Show>
        </div>
      </form>
      <div class="row">
        <div class="row meta" style={{ margin: 0 }}>
        <Show when={streaming()}><Mark status="running">{mode() === 'tailing' ? 'Live' : 'Streaming'}</Mark></Show>
        <span>{num(rows().length)} messages · {num(bytes())} B</span>
        <Show when={(filter().trim() || text().trim()) && mode() !== 'tailing'}><span>· {num(scanned())} scanned</span></Show>
        <Show when={!streaming()}><span>· {(elapsed() / 1000).toFixed(2)} s</span></Show>
        <Show when={mode() === 'tailing' && rows().length >= LIVE_CAP}><span>showing newest {num(LIVE_CAP)}</span></Show>
        </div>
        <span class="grow" />
        <Show when={mode() !== 'tailing'}>
          <a class="btn" href={`/api/clusters/${enc(props.c)}/topics/${enc(props.t.name)}/messages/export?${exportQs()}`} download title="Everything the query matches, not just the loaded page">Export CSV</a>
        </Show>
        <Show when={rows().length}>
          <button type="button" title="The loaded rows, as shown" onClick={() => saveFile(props.t.name + '.json', JSON.stringify(rows().map((m) => recordJson(props.t.name, m)), null, 2), 'application/json')}>Save JSON</button>
        </Show>
        <button type="button" onClick={() => setCopying(true)}>Copy to topic…</button>
        <Menu label="Serde options">
          <label class="field">
            <span>String encoding</span>
            <input type="text" class="mono" list="encodings" placeholder="utf-8" value={tuning().encoding ?? ''} onChange={(e) => change(() => setTuning({ ...tuning(), encoding: e.currentTarget.value.trim() || undefined }))} />
            <datalist id="encodings"><For each={['utf-8', 'utf-16le', 'utf-16be', 'iso-8859-1', 'windows-1252', 'euc-kr', 'shift_jis', 'gbk']}>{(l) => <option value={l} />}</For></datalist>
          </label>
          <label class="check"><input type="checkbox" checked={!!tuning().hexUpper} onChange={(e) => change(() => setTuning({ ...tuning(), hexUpper: e.currentTarget.checked || undefined }))} />Hex in upper case</label>
          <label class="field">
            <span>Hex separator</span>
            <input type="text" class="mono" maxlength="4" placeholder="none" value={tuning().hexSep ?? ''} onChange={(e) => change(() => setTuning({ ...tuning(), hexSep: e.currentTarget.value || undefined }))} />
          </label>
        </Menu>
        <details class="menu">
          <summary class="btn">Columns</summary>
          <div>
            <label class="field">
              <span>Also show value fields</span>
              <input type="text" class="mono" aria-label="Value fields" placeholder="user.id, amount" value={projection()} onChange={(e) => setProjection(e.currentTarget.value)} />
            </label>
            <For each={COLUMNS}>
              {(c) => (
                <label class="check"><input type="checkbox" checked={shows(c)} onChange={(e) => setColumns(COLUMNS.filter((x) => (x === c ? e.currentTarget.checked : shows(x))))} />{c}</label>
              )}
            </For>
          </div>
        </details>
        <button type="button" onClick={() => setProducing(true)}>Produce</button>
      </div>
      <Show when={producing() || again()}>
        <Produce c={props.c} t={props.t} init={again()} tuning={tuning()} onClose={() => (setProducing(false), setAgain(undefined))} onDone={() => mode() !== 'tailing' && run()} />
      </Show>
      <Show when={copying()}><CopyTo c={props.c} t={props.t} filter={cel()} partition={partition()} onClose={() => setCopying(false)} /></Show>
      <Show when={error()}><div class="notice danger" role="alert">{error()}</div></Show>
      <Show when={done()?.partial}><div class="notice">Some partitions did not answer in time. The result is incomplete.</div></Show>
      <Show
        when={rows().length}
        fallback={<Show when={!error()}><Empty>{streaming() ? (mode() === 'tailing' ? 'Waiting for new messages…' : 'Loading…') : 'No messages.'}</Empty></Show>}
      >
        <table>
          <thead>
            <tr><DiscloseHead /><For each={columns()}>{(c) => <th class={c === 'Partition' || c === 'Offset' ? 'num' : undefined} style={{ width: WIDTH[c] }}>{c}</th>}</For><For each={fields()}>{(f) => <th class="mono">{f}</th>}</For></tr>
          </thead>
          <tbody ref={view.ref}>
            {gap(view.win().top)}
            <For each={rows().slice(view.win().start, view.win().end)}>
              {(m) => (
                <>
                  <tr class={['clickable', { open: open() === id(m) }]} onClick={() => toggle(m)}>
                    <Disclose open={open() === id(m)} onToggle={() => toggle(m)} />
                    <Show when={shows('Partition')}><td class="num">{m.partition}</td></Show>
                    <Show when={shows('Offset')}><td class="num">{num(m.offset)}</td></Show>
                    <Show when={shows('Timestamp')}><td class="mono" style={{ 'white-space': 'nowrap' }}>{time(m.timestamp)}</td></Show>
                    <Show when={shows('Key')}><td class="mono clip">{m.key ?? <span class="meta">null</span>}</td></Show>
                    <Show when={shows('Value')}><td class="mono clip">{m.value ?? <span class="meta">null</span>}</td></Show>
                    <Show when={shows('Headers')}><td class="mono clip">{m.headers.map((h) => h.key + '=' + (h.value ?? 'null')).join(', ')}</td></Show>
                    <For each={fields()}>{(f) => <td class="mono clip">{pluck(m, f)}</td>}</For>
                  </tr>
                  <Show when={open() === id(m)}>
                    <tr class="detail">
                      <td colspan={columns().length + fields().length + 1}>
                        <Load>
                          <Detail
                            c={props.c}
                            topic={props.t.name}
                            m={m}
                            serde={serde()}
                            onAgain={(f) => setAgain({ partition: f.partition, key: f.key, value: f.value, headers: f.headers.map((h) => h.key + ': ' + (h.value ?? '')).join('\n'), keySerde: writable(keySerde()), valueSerde: writable(valueSerde()) })}
                          />
                        </Load>
                      </td>
                    </tr>
                  </Show>
                </>
              )}
            </For>
            {gap(view.win().bottom)}
          </tbody>
        </table>
        <Show when={done()?.more}>
          <div class="row" style={{ 'justify-content': 'center', 'margin-top': '12px' }}>
            <button onClick={() => run(done()!.cursor)}>{mode() === 'backward' ? 'Load older' : 'Load newer'}</button>
          </div>
        </Show>
      </Show>
    </>
  );
}

type Copied = { copied: number; scanned: number; more: boolean; partial: boolean };

/** Copies records, as the bytes they are, to another topic of this or another cluster. */
function CopyTo(props: { c: string; t: Data; filter: string; partition: string; onClose: () => void }) {
  const clusters = createMemo(() => get<ClusterRef[]>('/clusters'));
  const [cluster, setCluster] = createSignal(props.c);
  const [target, setTarget] = createSignal('');
  const [filter, setFilter] = createSignal(props.filter);
  const [partition, setPartition] = createSignal(props.partition);
  const [from, setFrom] = createSignal('');
  const [to, setTo] = createSignal('');
  const [limit, setLimit] = createSignal('10000');
  const [keepPartition, setKeepPartition] = createSignal(false);
  const [keepTimestamp, setKeepTimestamp] = createSignal(true);
  const [result, setResult] = createSignal<Copied>();
  const task = useTask();
  const submit = (e: Event) => {
    e.preventDefault();
    setResult(undefined);
    const body = {
      targetCluster: cluster(), targetTopic: target().trim(), filter: filter().trim() || undefined, partitions: partition() === '' ? [] : [Number(partition())],
      timestamp: from() ? instant(from()) : undefined, toTimestamp: to() ? instant(to()) : undefined, limit: Number(limit()), keepPartition: keepPartition(), keepTimestamp: keepTimestamp(),
    };
    return task.run(async () => setResult(await post<Copied>(`/clusters/${enc(props.c)}/topics/${enc(props.t.name)}/copy`, body)));
  };
  return (
    <Drawer title="Copy records to a topic" onClose={props.onClose}>
      <form onSubmit={submit}>
        <Load>
          <Field label="Target cluster">
            <select value={cluster()} onChange={(e) => setCluster(e.currentTarget.value)}>
              <For each={clusters()}>{(x) => <option value={x.name}>{x.name}</option>}</For>
            </select>
          </Field>
        </Load>
        <Field label="Target topic" hint="It must exist already"><input type="text" class="mono" required autofocus value={target()} onInput={(e) => setTarget(e.currentTarget.value)} /></Field>
        <Field label="Only records matching" hint="CEL over the record as text; empty copies everything"><input type="text" class="mono" value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} /></Field>
        <Field label="From partition">
          <select value={partition()} onChange={(e) => setPartition(e.currentTarget.value)}>
            <option value="">All partitions</option>
            <For each={props.t.partitions}>{(x) => <option value={String(x.id)}>Partition {x.id}</option>}</For>
          </select>
        </Field>
        <Field label="From time (UTC)" hint="Empty starts at the oldest record"><input type="datetime-local" step="1" value={from()} onInput={(e) => setFrom(e.currentTarget.value)} /></Field>
        <Field label="Until time (UTC)" hint="Empty stops at the newest record as of now"><input type="datetime-local" step="1" value={to()} onInput={(e) => setTo(e.currentTarget.value)} /></Field>
        <Field label="At most" hint="Records, oldest first"><input type="number" min="1" max="1000000" required value={limit()} onInput={(e) => setLimit(e.currentTarget.value)} /></Field>
        <label class="check"><input type="checkbox" checked={keepTimestamp()} onChange={(e) => setKeepTimestamp(e.currentTarget.checked)} />Keep timestamps</label>{' '}
        <label class="check"><input type="checkbox" checked={keepPartition()} onChange={(e) => setKeepPartition(e.currentTarget.checked)} />Keep partition numbers</label>
        <Notice error={task.error()} />
        <Show when={result()}>
          {(r) => (
            <div class="notice" role="status">
              Copied {num(r().copied)} of {num(r().scanned)} records read.{r().more ? ' More match beyond the limit.' : ''}{r().partial ? ' Some partitions did not answer; the copy is incomplete.' : ''}
            </div>
          )}
        </Show>
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>{task.busy() ? 'Copying…' : 'Copy'}</button></div>
      </form>
    </Drawer>
  );
}

function Consumers(props: { c: string; topic: string }) {
  const groups = createMemo(() => get<TopicGroup[]>(`/clusters/${enc(props.c)}/topics/${enc(props.topic)}/groups`));
  return (
    <Load>
      <Show when={groups().length} fallback={<Empty>No group has committed offsets for this topic.</Empty>}>
        <table>
          <thead><tr><th>Group</th><th>State</th><th class="num">Lag</th></tr></thead>
          <tbody>
            <For each={groups()}>
              {(g) => (
                <tr>
                  <td><a href={`/c/${enc(props.c)}/groups/${enc(g.id)}`}>{g.id}</a></td>
                  <td>{g.state ?? 'Unknown'}</td>
                  <td class="num">{num(g.lag)}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Load>
  );
}

function Producers(props: { path: string }) {
  const list = createMemo(() => get<ActiveProducer[]>(props.path + '/producers'));
  return (
    <Load>
      <Show when={list().length} fallback={<Empty>No active producers. A partition forgets an idempotent producer once its records expire.</Empty>}>
        <table>
          <thead><tr><th class="num">Partition</th><th class="num">Producer ID</th><th class="num">Epoch</th><th class="num">Last sequence</th><th>Last write</th><th class="num">Open transaction from</th></tr></thead>
          <tbody>
            <For each={list()}>
              {(p) => (
                <tr>
                  <td class="num">{p.partition}</td>
                  <td class="num">{p.producerId}</td>
                  <td class="num">{p.producerEpoch}</td>
                  <td class="num">{num(p.lastSequence)}</td>
                  <td class="mono">{p.lastTimestamp == null ? '–' : time(p.lastTimestamp)}</td>
                  <td class="num">{num(p.transactionStartOffset)}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Load>
  );
}

function Connectors(props: { c: string; path: string }) {
  const list = createMemo(() => get<TopicConnector[]>(props.path + '/connectors'));
  return (
    <Load>
      <Show when={list().length} fallback={<Empty>No connector reads or writes this topic.</Empty>}>
        <table>
          <thead><tr><th>Connector</th><th>Connect</th><th>Type</th><th>State</th></tr></thead>
          <tbody>
            <For each={list()}>
              {(r) => (
                <tr>
                  <td><a href={`/c/${enc(props.c)}/connect/${enc(r.connect)}/${enc(r.name)}`}>{r.name}</a></td>
                  <td>{r.connect}</td>
                  <td>{r.kind ?? '–'}</td>
                  <td><Mark status={r.state === 'RUNNING' ? 'success' : r.state === 'FAILED' ? 'danger' : 'neutral'}>{r.state ?? 'UNKNOWN'}</Mark></td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Load>
  );
}

function AddPartitions(props: { path: string; current: number; onClose: () => void; onDone: () => void }) {
  const [total, setTotal] = createSignal(String(props.current + 1));
  const task = useTask();
  const submit = async (e: Event) => {
    e.preventDefault();
    if (await task.run(() => post(props.path + '/partitions', { total: Number(total()) }))) props.onDone();
  };
  return (
    <Drawer title="Add partitions" onClose={props.onClose}>
      <form onSubmit={submit}>
        <div class="notice">Partitions can only be added. Records with the same key may land on a different partition afterwards.</div>
        <Field label="Total partitions" hint={`Currently ${props.current}`}>
          <input type="number" min={props.current + 1} required autofocus value={total()} onInput={(e) => setTotal(e.currentTarget.value)} />
        </Field>
        <Notice error={task.error()} />
        <div class="row end"><button type="submit" class="primary" disabled={task.busy()}>Add</button></div>
      </form>
    </Drawer>
  );
}

type Sizes = { min: number; max: number; sum: number };
type AnalysisData = {
  messages: number; cut: boolean; partial: boolean; minTimestamp: number | null; maxTimestamp: number | null;
  nullKeys: number; nullValues: number; withHeaders: number; keySize: Sizes; valueSize: Sizes;
  distinctKeys: number; distinctKeysCapped: boolean; topKeys: [string, number][];
  partitions: Record<string, { messages: number; bytes: number; minOffset: number; maxOffset: number }>;
  hourly: Record<string, number>;
};

function Analysis(props: { path: string }) {
  const [sample, setSample] = createSignal(10000);
  const [version, reload] = useReload();
  const data = createMemo(() => (version(), get<AnalysisData>(props.path + '/analysis', { sample: String(sample()) })));
  const size = (s: Sizes, n: number) => (n ? `${bytes(s.min)} / ${bytes(Math.round(s.sum / n))} / ${bytes(s.max)}` : '–');
  const peak = () => Math.max(1, ...Object.values(data().hourly));
  return (
    <>
      <div class="row">
        <select aria-label="Sample" value={String(sample())} onChange={(e) => setSample(Number(e.currentTarget.value))}>
          <For each={[1000, 10000, 50000, 200000]}>{(n) => <option value={String(n)}>Newest {num(n)}</option>}</For>
        </select>
        <button onClick={reload}>Run again</button>
        <span class="meta">Reads the records themselves, so a large sample takes a while. Stops after 30 s.</span>
      </div>
      <Load>
        <Show when={data().partial}><div class="notice">Some partitions did not answer in time. The result is incomplete.</div></Show>
        <Show when={data().messages} fallback={<Empty>No messages.</Empty>}>
          <div class="stats">
            <Stat label={data().cut ? 'Messages (sample)' : 'Messages (all)'} value={num(data().messages)} />
            <Stat label="Distinct keys" value={(data().distinctKeysCapped ? '≥ ' : '') + num(data().distinctKeys)} />
            <Stat label="Null keys" value={num(data().nullKeys)} />
            <Stat label="Tombstones" value={num(data().nullValues)} />
            <Stat label="With headers" value={num(data().withHeaders)} />
          </div>
          <table>
            <tbody>
              <tr><th>Time span</th><td class="mono">{time(data().minTimestamp!)} – {time(data().maxTimestamp!)}</td></tr>
              <tr><th>Key size, min / avg / max</th><td class="mono">{size(data().keySize, data().messages - data().nullKeys)}</td></tr>
              <tr><th>Value size, min / avg / max</th><td class="mono">{size(data().valueSize, data().messages - data().nullValues)}</td></tr>
              <tr><th>Total size</th><td class="mono">{bytes(data().keySize.sum + data().valueSize.sum)}</td></tr>
            </tbody>
          </table>
          <h3>Partitions</h3>
          <table>
            <thead><tr><th class="num">Partition</th><th class="num">Messages</th><th class="num">Size</th><th class="num">First offset</th><th class="num">Last offset</th></tr></thead>
            <tbody>
              <For each={Object.entries(data().partitions)}>
                {([p, s]) => <tr><td class="num">{p}</td><td class="num">{num(s.messages)}</td><td class="num">{bytes(s.bytes)}</td><td class="num">{num(s.minOffset)}</td><td class="num">{num(s.maxOffset)}</td></tr>}
              </For>
            </tbody>
          </table>
          <h3>Messages per hour</h3>
          <table>
            <tbody>
              <For each={Object.entries(data().hourly)}>
                {([h, n]) => (
                  <tr>
                    <td class="mono" style={{ width: '170px', 'white-space': 'nowrap' }}>{time(Number(h)).slice(0, 13)}:00</td>
                    <td class="num" style={{ width: '90px' }}>{num(n)}</td>
                    <td><div class="bar" style={{ width: (n / peak()) * 100 + '%' }} /></td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <Show when={data().topKeys.length}>
            <h3>Most frequent keys</h3>
            <table>
              <thead><tr><th>Key</th><th class="num">Messages</th></tr></thead>
              <tbody><For each={data().topKeys}>{([k, n]) => <tr><td class="mono clip">{k}</td><td class="num" style={{ width: '120px' }}>{num(n)}</td></tr>}</For></tbody>
            </table>
          </Show>
        </Show>
      </Load>
    </>
  );
}

const cellText = (v: unknown) => (v == null ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v));

/** One SELECT over the newest records of the topic, loaded into a table for the query. */
function Sql(props: { path: string; topic: string }) {
  const [sql, setSql] = createSignal('SELECT partition, offset, key, value\nFROM messages\nORDER BY timestamp DESC\nLIMIT 50');
  const [records, setRecords] = createSignal('10000');
  const [serde, setSerde] = createSignal('');
  const [result, setResult] = createSignal<SqlResult>();
  const task = useTask();
  const run = () => {
    setResult(undefined);
    const qs = new URLSearchParams({ limit: records(), ...(serde() ? { valueSerde: serde() } : {}) });
    return task.run(async () => void setResult(await post<SqlResult>(`${props.path}/sql?${qs}`, { sql: sql() })));
  };
  return (
    <>
      <form onSubmit={(e) => (e.preventDefault(), run())}>
        <CodeInput label="SQL" rows={7} required value={sql()} onInput={setSql} onKeyDown={(e) => (e.metaKey || e.ctrlKey) && e.key === 'Enter' && run()} />
        <div class="row" style={{ 'margin-top': '8px' }}>
          <button type="submit" class="primary" disabled={task.busy()}>{task.busy() ? 'Running…' : 'Run'}</button>
          <select aria-label="Records to load" value={records()} onChange={(e) => setRecords(e.currentTarget.value)}>
            <For each={['1000', '10000', '100000']}>{(n) => <option value={n}>Newest {num(Number(n))} records</option>}</For>
          </select>
          <select aria-label="Value serde" value={serde()} onChange={(e) => setSerde(e.currentTarget.value)}>
            <For each={SERDES}>{([v, l]) => <option value={v}>Value: {l}</option>}</For>
          </select>
          <span class="meta">Table <span class="mono">messages(partition, offset, timestamp, key, value, headers)</span>. JSON fields: <span class="mono">value -&gt;&gt; '$.user.id'</span>.</span>
        </div>
      </form>
      <Notice error={task.error()} />
      <Show when={result()}>
        {(r) => (
          <>
            <div class="row meta" role="status">
              <span>{num(r().rows.length)} rows from {num(r().loaded)} records{r().cut ? ' · more rows matched than are shown' : ''}{r().more ? ' · the topic has older records that were not loaded' : ''}</span>
              <span class="grow" />
              <Show when={r().rows.length}><button onClick={() => saveCsv(props.topic + '-query', r().columns, r().rows.map((row) => row.map((v) => (v == null ? '' : cellText(v)))))}>Export CSV</button></Show>
            </div>
            <Show when={r().rows.length} fallback={<Empty>No rows.</Empty>}>
              <table>
                <thead><tr><For each={r().columns}>{(c) => <th>{c}</th>}</For></tr></thead>
                <tbody><For each={r().rows}>{(row) => <tr><For each={row}>{(v) => <td class="mono clip" style={{ 'max-width': '480px' }}>{cellText(v)}</td>}</For></tr>}</For></tbody>
              </table>
            </Show>
          </>
        )}
      </Show>
    </>
  );
}

export function Topic() {
  const params = useParams();
  const nav = useNavigate();
  const base = () => `/c/${enc(params.c!)}/topics`;
  const path = () => `/clusters/${enc(params.c!)}/topics/${enc(params.name!)}`;
  const [version, reload] = useReload();
  const topic = createMemo(() => (version(), get<Data>(path())));
  const [dialog, setDialog] = createSignal<'partitions' | 'purge' | 'delete' | 'replication' | 'recreate'>();
  // The Connectors tab shows only where a Connect cluster is configured.
  const connect = createMemo(() => get<ClusterRef[]>('/clusters').then((l) => !!l.find((x) => x.name === params.c)?.connect, () => false));
  const close = () => setDialog(undefined);
  // What the catalog says; a topic it does not know has nothing to show.
  const meta = createMemo(() => get<TopicMeta>(path() + '/meta').catch((): TopicMeta => ({ owner: null, description: null, labels: [], docs: null })));
  return (
    <Found crumbs={<a href={base()}>Topics</a>} title={params.name} ready={topic}>
    <Page
      crumbs={<a href={base()}>Topics</a>}
      title={params.name}
      actions={
        <div class="row" style={{ margin: 0 }}>
          <Menu label="More">
            <button onClick={() => setDialog('replication')}>Replication factor…</button>
            <button onClick={() => nav(`${base()}?clone=${enc(params.name!)}`)}>Clone…</button>
            <button onClick={() => setDialog('recreate')}>Recreate…</button>
          </Menu>
          <button onClick={() => setDialog('partitions')}>Add partitions</button>
          <button onClick={() => setDialog('purge')}>Purge</button>
          <button onClick={() => setDialog('delete')}>Delete</button>
        </div>
      }
    >
      <Tabs base={base() + '/' + enc(params.name!)} items={[['', 'Overview'], ['messages', 'Messages'], ['consumers', 'Consumers'], ['producers', 'Producers'], ...(connect() ? [['connectors', 'Connectors'] as [string, string]] : []), ['config', 'Config'], ['acls', 'ACLs'], ['analysis', 'Analysis'], ['sql', 'SQL'], ...(meta().docs ? [['docs', 'Docs'] as [string, string]] : [])]} />
      <Show when={meta().description || meta().owner || meta().labels.length}>
        <div class="row meta" aria-label="Catalog">
          <Show when={meta().owner}><span>Owner <span class="mono">{meta().owner}</span></span></Show>
          <For each={meta().labels}>{(l) => <a href={`${base()}?label=${encodeURIComponent(l)}`}><Mark status="neutral">{l}</Mark></a>}</For>
          <Show when={meta().description}><span>{meta().description}</span></Show>
        </div>
      </Show>
      <Show when={params.tab === 'docs' && meta().docs}>{(d) => <Markdown text={d()} />}</Show>
      <Show when={params.tab === 'sql'}><Sql path={path()} topic={params.name!} /></Show>
      <Show when={dialog() === 'recreate'}>
        <Confirm title="Recreate topic" expect={params.name!} action="Recreate" onClose={close} onConfirm={() => post(path() + '/recreate').then(reload)}>
          <div>Deletes the topic and creates it again with the same partitions, replication and configs. Its records, and the offsets groups hold for it, are gone.</div>
        </Confirm>
      </Show>
      <Show when={dialog() === 'purge'}>
        <Confirm title="Purge topic" expect={params.name!} action="Purge" onClose={close} onConfirm={() => del(path() + '/messages').then(reload)}>
          <div>Deletes every record in every partition. Offsets keep counting from where they were.</div>
        </Confirm>
      </Show>
      <Show when={dialog() === 'delete'}>
        <Confirm title="Delete topic" expect={params.name!} action="Delete" onClose={close} onConfirm={() => del(path()).then(() => nav(base()))}>
          <div>Deletes the topic and all of its records. This cannot be undone.</div>
        </Confirm>
      </Show>
      <Show when={params.tab === 'consumers'}><Consumers c={params.c!} topic={params.name!} /></Show>
      <Show when={params.tab === 'producers'}><Producers path={path()} /></Show>
      <Show when={params.tab === 'connectors'}><Connectors c={params.c!} path={path()} /></Show>
      <Show when={params.tab === 'acls'}><ResourceAcls c={params.c!} type="TOPIC" name={params.name!} /></Show>
      <Show when={params.tab === 'config'}><ConfigTable path={path() + '/config'} /></Show>
      <Show when={params.tab === 'analysis'}><Analysis path={path()} /></Show>
      <Load>
        <Show when={dialog() === 'partitions'}>
          <AddPartitions path={path()} current={topic().partitions.length} onClose={close} onDone={() => (close(), reload())} />
        </Show>
        <Show when={dialog() === 'replication'}>
          <PlanDrawer c={params.c!} topic={params.name!} factor={topic().partitions[0]?.replicas.length} onClose={close} onDone={() => (close(), reload())} />
        </Show>
        <Show when={!params.tab}><Partitions t={topic()} path={path()} /></Show>
        <Show when={params.tab === 'messages'}><Messages c={params.c!} t={topic()} /></Show>
      </Load>
    </Page>
    </Found>
  );
}
