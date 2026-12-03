import { useLocation, useNavigate } from '@solidjs/router';
import type { JSX } from '@solidjs/web';
import { createMemo, Errored, For, Loading, Show } from 'solid-js';
import { type ClusterRef, enc, get, type Me, post } from './api';
import { Link } from './ui';
import { nextTheme, theme } from './theme';

/** `needs` names the integration a cluster must have configured for the entry to show. */
const NAV: [path: string, label: string, needs?: keyof ClusterRef][] = [
  ['', 'Overview'], ['brokers', 'Brokers'], ['topics', 'Topics'], ['groups', 'Consumer groups'],
  ['schemas', 'Schemas', 'schemaRegistry'], ['connect', 'Kafka Connect', 'connect'], ['ksql', 'ksqlDB', 'ksql'], ['acls', 'ACLs'],
  ['quotas', 'Quotas'], ['transactions', 'Transactions'], ['metrics', 'Metrics'],
];

export function Shell(props: { children?: JSX.Element }) {
  const loc = useLocation();
  const nav = useNavigate();
  const cluster = createMemo(() => {
    const m = loc.pathname.match(/^\/c\/([^/]+)/);
    return m ? decodeURIComponent(m[1]) : undefined;
  });
  const clusters = createMemo(() => get<ClusterRef[]>('/clusters'));
  const me = createMemo(() => get<Me>('/auth/me'));
  const signOut = async () => {
    await post('/auth/logout');
    location.assign('/login');
  };

  return (
    <Show when={loc.pathname !== '/login'} fallback={props.children}>
    <div class="frame">
      <header class="topbar">
        <a class="logo" href="/">ottla</a>
        <Show when={cluster()}>
          <Errored fallback={() => <span class="mono">{cluster()}</span>}>
            <Loading>
              <select aria-label="Cluster" value={cluster()} onChange={(e) => nav('/c/' + enc(e.currentTarget.value))}>
                <For each={clusters()}>{(c) => <option value={c.name}>{c.name}</option>}</For>
              </select>
            </Loading>
          </Errored>
          <form role="search" onSubmit={(e) => (e.preventDefault(), nav(`/c/${enc(cluster()!)}/search?q=` + encodeURIComponent(new FormData(e.currentTarget).get('q') as string)))}>
            <input type="search" name="q" aria-label="Search this cluster" placeholder="Search topics, groups, schemas, connectors" style={{ width: '320px' }} />
          </form>
        </Show>
        <span class="grow" />
        <button onClick={nextTheme} title="Switch between the system's theme, light and dark">Theme: {theme()}</button>
        <Errored fallback={() => null}>
          <Loading>
            <Show when={me().user}>
              <span class="mono">{me().user}</span>
              <button onClick={signOut}>Sign out</button>
            </Show>
          </Loading>
        </Errored>
      </header>
      <nav class="sidebar">
        <Show when={cluster()}>
          {(c) => (
            <>
              <div class="label">Cluster</div>
              <Errored fallback={() => null}>
                <Loading>
                  <For each={NAV.filter(([, , needs]) => !needs || clusters().find((x) => x.name === c())?.[needs])}>
                    {([path, label]) => <Link href={'/c/' + enc(c()) + (path && '/' + path)} end={!path}>{label}</Link>}
                  </For>
                </Loading>
              </Errored>
            </>
          )}
        </Show>
        <div class="label">ottla</div>
        <Link href="/" end>All clusters</Link>
        <Link href="/settings">Settings</Link>
      </nav>
      <main class="work">{props.children}</main>
    </div>
    </Show>
  );
}
