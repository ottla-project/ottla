import { useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { enc, get, post } from '../api';
import { Code, CodeInput } from '../code';
import type { KsqlObjects, KsqlResult as Result } from '../api.gen';
import { Confirm, Empty, Load, Mark, Notice, num, Page, Tabs, useReload, useTask } from '../ui';


const cell = (v: unknown) => (v == null ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v));

/** ksqlDB answers each statement with one object whose list, if any, sits under a key named after it. */
function Statement(props: { s: Record<string, unknown> }) {
  const list = () => Object.values(props.s).find((v): v is Record<string, unknown>[] => Array.isArray(v) && v.length > 0 && typeof v[0] === 'object');
  const keys = () => Object.keys(list()![0]);
  return (
    <>
      <div class="meta">{String(props.s.statementText ?? '')}</div>
      <Show when={list()} fallback={<Code text={JSON.stringify(props.s.commandStatus ?? props.s, null, 2)} lang="json" />}>
        <table>
          <thead><tr><For each={keys()}>{(k) => <th>{k}</th>}</For></tr></thead>
          <tbody><For each={list()}>{(r) => <tr><For each={keys()}>{(k) => <td class="mono">{cell(r[k])}</td>}</For></tr>}</For></tbody>
        </table>
      </Show>
    </>
  );
}

const LISTS = {
  streams: { columns: ['name', 'topic', 'keyFormat', 'valueFormat', 'isWindowed'], empty: 'No streams. CREATE STREAM makes one.' },
  tables: { columns: ['name', 'topic', 'keyFormat', 'valueFormat', 'isWindowed'], empty: 'No tables. CREATE TABLE makes one.' },
  queries: { columns: ['id', 'queryType', 'state', 'sinks', 'queryString'], empty: 'No running queries.' },
};

/** What the server has: streams, tables, or the queries that keep running. */
function Objects(props: { c: string; kind: keyof typeof LISTS }) {
  const [version, reload] = useReload();
  const objects = createMemo(() => (version(), get<KsqlObjects>(`/clusters/${enc(props.c)}/ksql/objects`)));
  const [ending, setEnding] = createSignal<string>();
  const list = () => LISTS[props.kind];
  return (
    <Load>
      <Show when={ending()}>
        {(id) => (
          <Confirm title="Terminate query" action="Terminate" onClose={() => setEnding(undefined)} onConfirm={() => post(`/clusters/${enc(props.c)}/ksql`, { ksql: `TERMINATE ${id()};` }).then(reload)}>
            <div>Stops <span class="mono">{id()}</span>. What it has written stays in its sink topic.</div>
          </Confirm>
        )}
      </Show>
      <Show when={objects()[props.kind].length} fallback={<Empty>{list().empty}</Empty>}>
        <table>
          <thead><tr><For each={list().columns}>{(k) => <th>{k}</th>}</For><Show when={props.kind === 'queries'}><th /></Show></tr></thead>
          <tbody>
            <For each={objects()[props.kind]}>
              {(r) => (
                <tr>
                  <For each={list().columns}>
                    {(k) => <td class={['mono', { clip: k === 'queryString' }]} style={k === 'queryString' ? { 'max-width': '480px' } : undefined} title={k === 'queryString' ? cell(r[k]) : undefined}>{k === 'topic' && r[k] ? <a href={`/c/${enc(props.c)}/topics/${enc(String(r[k]))}`}>{cell(r[k])}</a> : cell(r[k])}</td>}
                  </For>
                  <Show when={props.kind === 'queries'}><td><button onClick={() => setEnding(String(r.id))}>Terminate</button></td></Show>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Load>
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
      <Tabs base={`/c/${enc(params.c!)}/ksql`} items={[['', 'Editor'], ['streams', 'Streams'], ['tables', 'Tables'], ['queries', 'Queries']]} />
      <Show when={params.tab}><Objects c={params.c!} kind={params.tab as keyof typeof LISTS} /></Show>
      <Show when={!params.tab}>
      <form onSubmit={(e) => (e.preventDefault(), run())}>
        <CodeInput label="Statement" lang="sql" rows={8} required value={sql()} onInput={setSql} onKeyDown={(e) => (e.metaKey || e.ctrlKey) && e.key === 'Enter' && run()} />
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
      </Show>
    </Page>
  );
}
