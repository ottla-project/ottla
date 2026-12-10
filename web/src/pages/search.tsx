import { useLocation, useParams } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { type ClusterRef, enc, get, type MessageHit } from '../api';
import { Empty, Load, Notice, Page, time } from '../ui';

type Hits = { topics: string[]; groups: string[]; schemas: string[]; connectors: [string, string][] };

function Section(props: { title: string; items: [label: string, href: string][] }) {
  return (
    <Show when={props.items.length}>
      <h2>{props.title} · {props.items.length}</h2>
      <table>
        <tbody><For each={props.items}>{([label, href]) => <tr><td class="mono"><a href={href}>{label}</a></td></tr>}</For></tbody>
      </table>
    </Show>
  );
}

/** Records from the message index; odd snippet parts are what matched. */
function Messages(props: { base: string; hits: MessageHit[] }) {
  return (
    <Show when={props.hits.length}>
      <h2>Messages · {props.hits.length}</h2>
      <table>
        <thead><tr><th>Topic</th><th>Partition · offset</th><th>Time</th><th>Match</th></tr></thead>
        <tbody>
          <For each={props.hits}>
            {(h) => (
              <tr>
                <td class="mono">{h.topic}</td>
                <td class="mono"><a href={`${props.base}/topics/${enc(h.topic)}/messages?mode=forward&partition=${h.partition}&offset=${h.offset}`}>{h.partition} · {h.offset}</a></td>
                <td class="mono" style={{ 'white-space': 'nowrap' }}>{time(h.timestamp)}</td>
                <td class="mono"><For each={h.snippet}>{(part, i) => (i() % 2 ? <mark>{part}</mark> : part)}</For></td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </Show>
  );
}

export function Search() {
  const params = useParams();
  const loc = useLocation();
  const q = () => new URLSearchParams(loc.search).get('q') ?? '';
  const hits = createMemo(() => get<Hits>(`/clusters/${enc(params.c!)}/search`, { q: q() }));
  const indexed = createMemo(() => get<ClusterRef[]>('/clusters').then((l) => !!l.find((x) => x.name === params.c)?.messageIndex, () => false));
  const messages = createMemo(() =>
    indexed() && q().trim()
      ? get<MessageHit[]>(`/clusters/${enc(params.c!)}/search/messages`, { q: q() }).then((h) => ({ h, error: undefined }), (e: Error) => ({ h: [] as MessageHit[], error: e.message }))
      : { h: [] as MessageHit[], error: undefined },
  );
  const base = () => `/c/${enc(params.c!)}`;
  const total = () => hits().topics.length + hits().groups.length + hits().schemas.length + hits().connectors.length + messages().h.length;
  const nothing = () => (indexed() ? 'Nothing has a name or message matching that.' : 'Nothing has a name matching that.');
  return (
    <Page crumbs={params.c} title={`Search: ${q()}`}>
      <Load>
        <Notice error={messages().error} />
        <Show when={total()} fallback={<Empty>{q().trim() ? nothing() : 'Type a name, or part of one, in the search box.'}</Empty>}>
          <Section title="Topics" items={hits().topics.map((t) => [t, `${base()}/topics/${enc(t)}`])} />
          <Section title="Consumer groups" items={hits().groups.map((g) => [g, `${base()}/groups/${enc(g)}`])} />
          <Section title="Schemas" items={hits().schemas.map((s) => [s, `${base()}/schemas/${enc(s)}`])} />
          <Section title="Connectors" items={hits().connectors.map(([c, n]) => [`${c} / ${n}`, `${base()}/connect/${enc(c)}/${enc(n)}`])} />
          <Messages base={base()} hits={messages().h} />
        </Show>
      </Load>
    </Page>
  );
}
