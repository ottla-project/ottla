import { useParams } from '@solidjs/router';
import { createSignal, For, Show } from 'solid-js';
import { enc, post } from '../api';
import { Empty, Mark, Notice, num, Page, useTask } from '../ui';

type Result = { query?: { columns: string[]; rows: unknown[][]; cut: boolean }; statements?: Record<string, unknown>[] };

const cell = (v: unknown) => (v == null ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v));

/** ksqlDB answers each statement with one object whose list, if any, sits under a key named after it. */
function Statement(props: { s: Record<string, unknown> }) {
  const list = () => Object.values(props.s).find((v): v is Record<string, unknown>[] => Array.isArray(v) && v.length > 0 && typeof v[0] === 'object');
  const keys = () => Object.keys(list()![0]);
  return (
    <>
      <div class="meta">{String(props.s.statementText ?? '')}</div>
      <Show when={list()} fallback={<pre>{JSON.stringify(props.s.commandStatus ?? props.s, null, 2)}</pre>}>
        <table>
          <thead><tr><For each={keys()}>{(k) => <th>{k}</th>}</For></tr></thead>
          <tbody><For each={list()}>{(r) => <tr><For each={keys()}>{(k) => <td class="mono">{cell(r[k])}</td>}</For></tr>}</For></tbody>
        </table>
      </Show>
    </>
  );
}

export function Ksql() {
  const params = useParams();
  const [sql, setSql] = createSignal('SHOW STREAMS;');
  const [result, setResult] = createSignal<Result>();
  const task = useTask();
  const run = (text = sql()) => {
    setSql(text);
    setResult(undefined);
    return task.run(async () => setResult(await post<Result>(`/clusters/${enc(params.c!)}/ksql`, { ksql: text })));
  };
  return (
    <Page crumbs={params.c} title="ksqlDB">
      <form onSubmit={(e) => (e.preventDefault(), run())}>
        <textarea rows="8" style={{ width: '100%' }} spellcheck={false} aria-label="Statement" value={sql()} onInput={(e) => setSql(e.currentTarget.value)} onKeyDown={(e) => (e.metaKey || e.ctrlKey) && e.key === 'Enter' && run()} />
        <div class="row" style={{ 'margin-top': '8px' }}>
          <button type="submit" class="primary" disabled={task.busy()}>Run</button>
          <For each={['SHOW STREAMS;', 'SHOW TABLES;', 'SHOW QUERIES;', 'SHOW TOPICS;']}>{(s) => <button type="button" disabled={task.busy()} onClick={() => run(s)}>{s.slice(0, -1)}</button>}</For>
          <Show when={task.busy()}><Mark status="running">Running</Mark></Show>
          <span class="meta">Ctrl+Enter runs. Queries stop after 1,000 rows or 10 s.</span>
        </div>
      </form>
      <Notice error={task.error()} />
      <Show when={result()?.statements}>{(list) => <For each={list()}>{(s) => <Statement s={s} />}</For>}</Show>
      <Show when={result()?.query}>
        {(q) => (
          <>
            <div class="meta">{num(q().rows.length)} rows{q().cut ? ' · stopped at the limit' : ''}</div>
            <Show when={q().rows.length} fallback={<Empty>No rows.</Empty>}>
              <table>
                <thead><tr><For each={q().columns}>{(c) => <th>{c}</th>}</For></tr></thead>
                <tbody><For each={q().rows}>{(r) => <tr><For each={r}>{(v) => <td class="mono">{cell(v)}</td>}</For></tr>}</For></tbody>
              </table>
            </Show>
          </>
        )}
      </Show>
    </Page>
  );
}
