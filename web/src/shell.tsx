import { useLocation, useNavigate } from '@solidjs/router';
import type { JSX } from '@solidjs/web';
import { createMemo, Errored, For, Loading, Show } from 'solid-js';
import { type ClusterRef, enc, get, type Me, post } from './api';
import { Link } from './ui';

const NAV: [path: string, label: string][] = [
  ['', 'Overview'], ['brokers', 'Brokers'], ['topics', 'Topics'], ['groups', 'Consumer groups'],
  ['schemas', 'Schemas'], ['connect', 'Kafka Connect'], ['ksql', 'ksqlDB'], ['acls', 'ACLs'],
  ['quotas', 'Quotas'], ['metrics', 'Metrics'],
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
        </Show>
        <span class="grow" />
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
              <For each={NAV}>{([path, label]) => <Link href={'/c/' + enc(c()) + (path && '/' + path)} end={!path}>{label}</Link>}</For>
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
