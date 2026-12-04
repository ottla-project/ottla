import { useLocation, useNavigate } from '@solidjs/router';
import type { JSX } from '@solidjs/web';
import { createMemo, Errored, For, Loading, Show } from 'solid-js';
import { type ClusterRef, enc, get, type Me, post } from './api';
import { Link } from './ui';
import { nextTheme, theme } from './theme';
import { toggleZone, zone } from './zone';

/** `needs` names the integration a cluster must have configured for the entry to show. */
const NAV: [path: string, label: string, needs?: keyof ClusterRef][] = [
  ['', 'Overview'], ['brokers', 'Brokers'], ['topics', 'Topics'], ['groups', 'Consumer groups'],
  ['schemas', 'Schemas', 'schemaRegistry'], ['connect', 'Kafka Connect', 'connect'], ['ksql', 'ksqlDB', 'ksql'], ['acls', 'ACLs'],
  ['quotas', 'Quotas'], ['transactions', 'Transactions'], ['metrics', 'Metrics'],
];

/** Monitor, sun, moon. */
const THEME_ICON = {
  auto: 'M3 4h18v12H3zM8 20h8M12 16v4',
  light: 'M12 8a4 4 0 1 0 0 8a4 4 0 0 0 0-8zM12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4',
  dark: 'M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z',
};

export function Shell(props: { children?: JSX.Element }) {
  const loc = useLocation();
  const nav = useNavigate();
  const cluster = createMemo(() => {
    const m = loc.pathname.match(/^\/c\/([^/]+)/);
    return m ? decodeURIComponent(m[1]) : undefined;
  });
  const clusters = createMemo(() => get<ClusterRef[]>('/clusters'));
  const known = () => clusters().some((x) => x.name === cluster());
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
              <Show when={known()} fallback={<span class="mono">{cluster()}</span>}>
                <select aria-label="Cluster" value={cluster()} onChange={(e) => nav('/c/' + enc(e.currentTarget.value))}>
                  <For each={clusters()}>{(c) => <option value={c.name}>{c.name}</option>}</For>
                </select>
                <form role="search" onSubmit={(e) => (e.preventDefault(), nav(`/c/${enc(cluster()!)}/search?q=` + encodeURIComponent(new FormData(e.currentTarget).get('q') as string)))}>
                  <input type="search" name="q" aria-label="Search this cluster" placeholder="Search topics, groups, schemas, connectors" style={{ width: '320px' }} />
                </form>
              </Show>
            </Loading>
          </Errored>
        </Show>
        <span class="grow" />
        <button class="mono" onClick={toggleZone} aria-label={'Time zone: ' + zone()} title="Times are shown and entered in this zone (click to switch)">{zone()}</button>
        <button class="icon" onClick={nextTheme} aria-label={'Theme: ' + theme()} title={`Theme: ${theme()} (click to switch)`}>
          <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path d={THEME_ICON[theme()]} />
          </svg>
        </button>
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
        <Show when={cluster()} fallback={<><Link href="/" end>All clusters</Link><Link href="/settings">Settings</Link></>}>
          {(c) => (
            <>
              <Errored fallback={() => null}>
                <Loading>
                  <Show when={!known()}><Link href="/" end>All clusters</Link></Show>
                  <For each={known() ? NAV.filter(([, , needs]) => !needs || clusters().find((x) => x.name === c())?.[needs]) : []}>
                    {([path, label]) => <Link href={'/c/' + enc(c()) + (path && '/' + path)} end={!path}>{label}</Link>}
                  </For>
                </Loading>
              </Errored>
            </>
          )}
        </Show>
      </nav>
      <main class="work">{props.children}</main>
    </div>
    </Show>
  );
}
