import { useParams } from '@solidjs/router';
import { BASE } from '../base';
import { createSignal, For, onSettled, Show } from 'solid-js';
import { enc, type Message } from '../api';
import { Json } from '../code';
import { Empty, Mark, num, Disclose, DiscloseHead, Page, time, useSearch } from '../ui';

type Row = Message & { topic: string };
type Mode = 'backward' | 'forward' | 'tailing';
/** Rows kept on screen; a search over many topics can return more than a table should hold. */
const CAP = 2000;

/** One search or live tail over several topics, merged by time. */
export function MultiMessages() {
  const params = useParams();
  const [sp, setSp] = useSearch();
  const [topics, setTopics] = createSignal(sp().get('topics') ?? '');
  const [mode, setMode] = createSignal<Mode>((sp().get('mode') as Mode) ?? 'backward');
  const [text, setText] = createSignal(sp().get('q') ?? '');
  const [filter, setFilter] = createSignal(sp().get('filter') ?? '');
  const [header, setHeader] = createSignal(sp().get('header') ?? '');
  const [headerValue, setHeaderValue] = createSignal(sp().get('headerValue') ?? '');
  const [limit, setLimit] = createSignal(Number(sp().get('limit') ?? 50));
  const [rows, setRows] = createSignal<Row[]>([]);
  const [streaming, setStreaming] = createSignal(false);
  const [error, setError] = createSignal<string>();
  const [scanned, setScanned] = createSignal<Record<string, number>>({});
  const [read, setRead] = createSignal<string[]>([]);
  const [partial, setPartial] = createSignal(false);
  const [open, setOpen] = createSignal<string>();
  const id = (m: Row) => m.topic + ':' + m.partition + ':' + m.offset;

  let es: EventSource | undefined;
  let buf: Row[] = [];
  let frame = 0;
  const drain = () => {
    frame = 0;
    const b = buf;
    buf = [];
    const order = mode() === 'forward' ? 1 : -1;
    setRows((r) => (mode() === 'tailing' ? [...b.reverse(), ...r] : [...r, ...b].sort((x, y) => order * (x.timestamp - y.timestamp))).slice(0, CAP));
  };
  const stop = () => {
    if (!es) return;
    es.close();
    es = undefined;
    cancelAnimationFrame(frame);
    drain();
    setStreaming(false);
  };
  const run = () => {
    stop();
    if (!topics().trim()) return;
    setRows([]);
    setScanned({});
    setRead([]);
    setPartial(false);
    setError(undefined);
    const quoted = JSON.stringify;
    const cel = [
      text().trim() && `(keyText.contains(${quoted(text().trim())}) || valueText.contains(${quoted(text().trim())}))`,
      header().trim() && `(${quoted(header().trim())} in headers && headers[${quoted(header().trim())}] == ${quoted(headerValue())})`,
      filter().trim() && `(${filter()})`,
    ].filter(Boolean).join(' && ');
    const qs = new URLSearchParams({ topics: topics(), mode: mode(), limit: String(limit()) });
    if (cel) qs.set('filter', cel);
    setSp({ topics: topics(), mode: mode() === 'backward' ? undefined : mode(), q: text() || undefined, filter: filter() || undefined, header: header() || undefined, headerValue: header() ? headerValue() : undefined, limit: limit() === 50 ? undefined : String(limit()) });
    setStreaming(true);
    es = new EventSource(`${BASE}/api/clusters/${enc(params.c!)}/messages?${qs}`);
    es.addEventListener('message', (e) => {
      buf.push(JSON.parse(e.data));
      frame ||= requestAnimationFrame(drain);
    });
    es.addEventListener('progress', (e) => {
      const p = JSON.parse(e.data);
      setScanned((s) => ({ ...s, [p.topic]: p.scanned }));
    });
    es.addEventListener('done', (e) => {
      const d = JSON.parse(e.data);
      setScanned((s) => ({ ...s, [d.topic]: d.scanned }));
      setRead((r) => [...r, d.topic]);
      if (d.partial) setPartial(true);
    });
    es.addEventListener('end', stop);
    // The server's own error event has data; a refused request or a dropped connection has none.
    es.addEventListener('error', (e) => {
      const data = (e as MessageEvent).data;
      setError(data ? JSON.parse(data).error : 'The read was refused or the connection was lost. Check the topic names.');
      stop();
    });
  };
  onSettled(() => {
    run();
    return stop;
  });
  const total = () => Object.values(scanned()).reduce((a, n) => a + n, 0);
  return (
    <Page crumbs={params.c} title="Message search">
      <form class="rows" onSubmit={(e) => (e.preventDefault(), run())}>
        <div class="row">
          <input type="text" class="mono grow" aria-label="Topics" required placeholder="Topics: orders, payments-*" title="Names separated by commas or spaces; * matches any run of characters" value={topics()} onInput={(e) => setTopics(e.currentTarget.value)} />
          <select aria-label="Mode" value={mode()} onChange={(e) => setMode(e.currentTarget.value as Mode)}>
            <option value="backward">Newest first</option>
            <option value="forward">Oldest first</option>
            <option value="tailing">Live tail</option>
          </select>
          <Show when={mode() !== 'tailing'}>
            <select aria-label="Per topic" value={String(limit())} onChange={(e) => setLimit(Number(e.currentTarget.value))}>
              <For each={[10, 50, 100, 500]}>{(n) => <option value={String(n)}>{n} per topic</option>}</For>
            </select>
          </Show>
        </div>
        <div class="row">
          <input type="search" aria-label="Contains text" placeholder="Contains text" title="Looks in the key and the value" style={{ width: '160px' }} value={text()} onInput={(e) => setText(e.currentTarget.value)} />
          <input type="text" class="mono" aria-label="Header" placeholder="Header, e.g. traceparent" title="Follow one event across topics by a header it carries" style={{ width: '180px' }} value={header()} onInput={(e) => setHeader(e.currentTarget.value)} />
          <Show when={header().trim()}>
            <input type="text" class="mono" aria-label="Header value" placeholder="Header value" style={{ width: '220px' }} value={headerValue()} onInput={(e) => setHeaderValue(e.currentTarget.value)} />
          </Show>
          <input type="text" class="mono grow" aria-label="Filter" placeholder="CEL filter, e.g. value.amount > 1000" style={{ 'min-width': '200px' }} value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} />
          <Show when={streaming()} fallback={<button class="primary" type="submit">Run</button>}>
            <button type="button" onClick={stop}>Stop</button>
          </Show>
        </div>
      </form>
      <div class="row meta">
        <Show when={streaming()}><Mark status="running">{mode() === 'tailing' ? 'Live' : 'Streaming'}</Mark></Show>
        <span>{num(rows().length)} messages</span>
        <Show when={mode() !== 'tailing' && (read().length || total())}><span>· {num(read().length)} topics read · {num(total())} scanned</span></Show>
        <Show when={rows().length >= CAP}><span>· showing the first {num(CAP)}</span></Show>
      </div>
      <Show when={error()}><div class="notice danger" role="alert">{error()}</div></Show>
      <Show when={partial()}><div class="notice">Some partitions did not answer in time. The result is incomplete.</div></Show>
      <Show when={rows().length} fallback={<Show when={!error()}><Empty>{!topics().trim() ? 'Name the topics to read. Records come back merged by time.' : streaming() ? (mode() === 'tailing' ? 'Waiting for new messages…' : 'Loading…') : 'No messages.'}</Empty></Show>}>
        <table>
          <thead><tr><DiscloseHead /><th>Topic</th><th class="num">Partition</th><th class="num">Offset</th><th>Timestamp</th><th style={{ width: '16%' }}>Key</th><th style={{ width: '40%' }}>Value</th></tr></thead>
          <tbody>
            <For each={rows()}>
              {(m) => (
                <>
                  <tr class={['clickable', { open: open() === id(m) }]} onClick={() => setOpen(open() === id(m) ? undefined : id(m))}>
                    <Disclose open={open() === id(m)} onToggle={() => setOpen(open() === id(m) ? undefined : id(m))} />
                    <td>{m.topic}</td>
                    <td class="num">{m.partition}</td>
                    <td class="num">{num(m.offset)}</td>
                    <td class="mono" style={{ 'white-space': 'nowrap' }}>{time(m.timestamp)}</td>
                    <td class="mono clip">{m.key ?? <span class="meta">null</span>}</td>
                    <td class="mono clip">{m.value ?? <span class="meta">null</span>}</td>
                  </tr>
                  <Show when={open() === id(m)}>
                    <tr class="detail">
                      <td colspan="7">
                        <div class="row">
                          <a class="btn" href={`/c/${enc(params.c!)}/topics/${enc(m.topic)}/messages?mode=forward&partition=${m.partition}&offset=${m.offset}`}>Open in {m.topic}</a>
                          <Show when={m.truncated}><span class="meta">A preview; the topic's own view has the whole record.</span></Show>
                        </div>
                        <div class="meta">Value · {num(m.valueSize)} B</div>
                        <Json text={m.value} />
                        <div class="meta">Key · {num(m.keySize)} B</div>
                        <Json text={m.key} />
                        <Show when={m.headers.length}>
                          <div class="meta">Headers · {m.headers.length}</div>
                          <pre>{m.headers.map((h) => h.key + ': ' + (h.value ?? 'null')).join('\n')}</pre>
                        </Show>
                      </td>
                    </tr>
                  </Show>
                </>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Page>
  );
}
