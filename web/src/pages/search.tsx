import { useLocation, useParams } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { enc, get } from '../api';
import { Empty, Load, Page } from '../ui';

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

export function Search() {
  const params = useParams();
  const loc = useLocation();
  const q = () => new URLSearchParams(loc.search).get('q') ?? '';
  const hits = createMemo(() => get<Hits>(`/clusters/${enc(params.c!)}/search`, { q: q() }));
  const base = () => `/c/${enc(params.c!)}`;
  const total = () => hits().topics.length + hits().groups.length + hits().schemas.length + hits().connectors.length;
  return (
    <Page crumbs={params.c} title={`Search: ${q()}`}>
      <Load>
        <Show when={total()} fallback={<Empty>{q().trim() ? 'Nothing has a name matching that.' : 'Type a name, or part of one, in the search box.'}</Empty>}>
          <Section title="Topics" items={hits().topics.map((t) => [t, `${base()}/topics/${enc(t)}`])} />
          <Section title="Consumer groups" items={hits().groups.map((g) => [g, `${base()}/groups/${enc(g)}`])} />
          <Section title="Schemas" items={hits().schemas.map((s) => [s, `${base()}/schemas/${enc(s)}`])} />
          <Section title="Connectors" items={hits().connectors.map(([c, n]) => [`${c} / ${n}`, `${base()}/connect/${enc(c)}/${enc(n)}`])} />
        </Show>
      </Load>
    </Page>
  );
}
