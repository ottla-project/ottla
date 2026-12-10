import { useLocation, useNavigate } from '@solidjs/router';
import { BASE } from './base';
import type { JSX } from '@solidjs/web';
import { createEffect, createMemo, createSignal, Errored, For, Loading, Show } from 'solid-js';
import { type ClusterRef, denied, enc, get, type Me, post, setDenied } from './api';
import { Assistant } from './assistant';
import { Drawer, Field, Link, Mark, Notice, refreshEvery, setRefreshEvery, useTask } from './ui';
import { nextTheme, theme } from './theme';
import { toggleZone, zone } from './zone';
/** `needs` names the integration a cluster must have configured for the entry to show. */
const NAV: [path: string, label: string, needs?: keyof ClusterRef][] = [
  ['', 'Overview'], ['health', 'Health'], ['brokers', 'Brokers'], ['topics', 'Topics'], ['messages', 'Message search'], ['groups', 'Consumer groups'],
  ['schemas', 'Schemas', 'schemaRegistry'], ['connect', 'Kafka Connect', 'connect'], ['ksql', 'ksqlDB', 'ksql'], ['acls', 'ACLs'],
  ['quotas', 'Quotas'], ['transactions', 'Transactions'], ['metrics', 'Metrics'],
];

/** Monitor, sun, moon. */
const THEME_ICON = {
  auto: 'M3 4h18v12H3zM8 20h8M12 16v4',
  light: 'M12 8a4 4 0 1 0 0 8a4 4 0 0 0 0-8zM12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4',
  dark: 'M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z',
};

/** After `g`: where each key goes within the cluster. */
const GO: Record<string, [path: string, label: string]> = {
  o: ['', 'Overview'], h: ['health', 'Health'], b: ['brokers', 'Brokers'], t: ['topics', 'Topics'], m: ['messages', 'Message search'], g: ['groups', 'Consumer groups'],
  s: ['schemas', 'Schemas'], c: ['connect', 'Kafka Connect'], a: ['acls', 'ACLs'],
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
  const [help, setHelp] = createSignal(false);
  const assistant = createMemo(() => get<{ enabled: boolean; model?: string }>('/assistant').catch(() => ({ enabled: false, model: undefined })));
  const [chatting, setChatting] = createSignal(false);
  // A refused change can be handed to someone who may make it.
  const [asking, setAsking] = createSignal(false);
  const [asked, setAsked] = createSignal(false);
  const ask = useTask();
  const request = (e: SubmitEvent) => {
    e.preventDefault();
    const reason = String(new FormData(e.currentTarget as HTMLFormElement).get('reason') ?? '');
    ask.run(async () => {
      await post('/requests', { ...denied()!, reason });
      setDenied(undefined);
      setAsking(false);
      setAsked(true);
    });
  };
  let going = false;
  // Keys typed into a field belong to the field.
  window.addEventListener('keydown', (e) => {
    const t = e.target as HTMLElement;
    if (e.metaKey || e.ctrlKey || e.altKey || t.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(t.tagName)) return;
    const then = going;
    going = false;
    const here = /^\/c\/[^/]+/.exec(loc.pathname)?.[0];
    if (e.key === '?') setHelp(true);
    else if (e.key === 'Escape') setHelp(false);
    else if (e.key === '/') {
      e.preventDefault();
      document.querySelector<HTMLInputElement>('main input[type=search]')?.focus();
    } else if (then && here && GO[e.key]) nav(here + (GO[e.key][0] && '/' + GO[e.key][0]));
    else going = e.key === 'g';
  });
  const signOut = async () => {
    await post('/auth/logout');
    location.assign(BASE + '/login');
  };

  const links = () => (
    <Show when={cluster()} fallback={<><Link href="/" end>All clusters</Link><Link href="/alerts">Alerts</Link><Link href="/audit">Audit log</Link><Link href="/requests">Change requests</Link><Link href="/settings">Settings</Link></>}>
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
  );
  let drawer!: HTMLDialogElement;
  const [menuOpen, setMenuOpen] = createSignal(false);
  // Following a link in the drawer closes it.
  createEffect(() => loc.pathname, () => void (drawer?.open && drawer.close()));

  return (
    <Show when={loc.pathname !== '/login'} fallback={props.children}>
    <div class="frame">
      <header class="topbar">
        <button class="menu-button" aria-label="Menu" aria-controls="nav-drawer" aria-expanded={menuOpen() ? 'true' : 'false'} onClick={() => (drawer.showModal(), setMenuOpen(true))}>Menu</button>
        <a class="logo" href="/">ottla</a>
        <Show when={cluster()}>
          <Errored fallback={() => <span class="mono">{cluster()}</span>}>
            <Loading>
              <Show when={known()} fallback={<span class="mono">{cluster()}</span>}>
                <select aria-label="Cluster" value={cluster()} onChange={(e) => nav('/c/' + enc(e.currentTarget.value))}>
                  <For each={clusters()}>{(c) => <option value={c.name}>{c.name}</option>}</For>
                </select>
                <Show when={clusters().find((x) => x.name === cluster())?.readOnly}><Mark status="warning">Read-only</Mark></Show>
                <form role="search" onSubmit={(e) => (e.preventDefault(), nav(`/c/${enc(cluster()!)}/search?q=` + encodeURIComponent(new FormData(e.currentTarget).get('q') as string)))}>
                  <input type="search" name="q" aria-label="Search this cluster" placeholder="Search topics, groups, schemas, connectors" class="top-search" />
                </form>
              </Show>
            </Loading>
          </Errored>
        </Show>
        <span class="grow" />
        <select class="wide-only" aria-label="Auto refresh" title="Reloads lists and details on a timer while this tab is in view" value={String(refreshEvery())} onChange={(e) => setRefreshEvery(Number(e.currentTarget.value))}>
          <option value="0">Auto refresh off</option>
          <For each={[5, 10, 30, 60]}>{(s) => <option value={String(s * 1000)}>Refresh every {s} s</option>}</For>
        </select>
        <Loading><Show when={assistant().enabled}><button onClick={() => setChatting(true)}>Assistant</button></Show></Loading>
        <button class="icon" onClick={() => setHelp(true)} aria-label="Keyboard shortcuts" title="Keyboard shortcuts (?)">?</button>
        <button class="mono" onClick={toggleZone} aria-label={'Time zone: ' + zone()} title="Times are shown and typed in this zone (click to switch between UTC and this browser's zone)">{zone()}</button>
        <button class="icon" onClick={nextTheme} aria-label={'Theme: ' + theme()} title={`Theme: ${theme()} (click to switch)`}>
          <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path d={THEME_ICON[theme()]} />
          </svg>
        </button>
        <Errored fallback={() => null}>
          <Loading>
            <Show when={me().user}>
              <span class="mono wide-only">{me().user}</span>
              <Show when={!me().proxy}><button onClick={signOut}>Sign out</button></Show>
            </Show>
          </Loading>
        </Errored>
      </header>
      <nav class="sidebar">
        {links()}
      </nav>
      <dialog ref={drawer} id="nav-drawer" class="nav-drawer" aria-label="Navigation" onClose={() => setMenuOpen(false)} onClick={(e) => e.target === drawer && drawer.close()}>
        <nav class="sidebar">
          <button class="icon" aria-label="Close menu" autofocus onClick={() => drawer.close()}>×</button>
          {links()}
        </nav>
      </dialog>
      <main class="work">
        <Show when={denied()}>
          {(d) => (
            <div class="notice warning row" role="status">
              <span>You may not make this change yourself: <span class="mono">{d().method} {d().path}</span></span>
              <span class="grow" />
              <button onClick={() => (setAsked(false), setAsking(true))}>Ask for approval</button>
              <button onClick={() => setDenied(undefined)}>Dismiss</button>
            </div>
          )}
        </Show>
        <Show when={asked()}><div class="notice row" role="status"><span>Requested. It waits under <a href="/requests">Change requests</a>.</span><span class="grow" /><button onClick={() => setAsked(false)}>Dismiss</button></div></Show>
        {props.children}
      </main>
      <Show when={asking() && denied()}>
        {(d) => (
          <Drawer title="Ask for approval" onClose={() => setAsking(false)}>
            <form class="form" onSubmit={request}>
              <div class="mono">{d().method} {d().path}</div>
              <Show when={d().body != null}><pre>{JSON.stringify(d().body, null, 2)}</pre></Show>
              <Field label="Reason" hint="Shown to whoever decides"><input type="text" name="reason" required autofocus /></Field>
              <Notice error={ask.error()} />
              <div class="row"><button type="submit" class="primary" disabled={ask.busy()}>Send request</button></div>
            </form>
          </Drawer>
        )}
      </Show>
      <Show when={chatting()}><Assistant cluster={cluster()} model={assistant().model} onClose={() => setChatting(false)} /></Show>
      <Show when={help()}>
        <Drawer title="Keyboard shortcuts" onClose={() => setHelp(false)}>
          <table>
            <tbody>
              <tr><td><kbd>?</kbd></td><td>Show this list</td></tr>
              <tr><td><kbd>/</kbd></td><td>Go to the page's search box</td></tr>
              <tr><td><kbd>Esc</kbd></td><td>Close a drawer or dialog</td></tr>
              <tr><td><kbd>Ctrl</kbd>+<kbd>Enter</kbd></td><td>Run the statement in the SQL editor</td></tr>
              <For each={Object.entries(GO)}>{([k, [, label]]) => <tr><td><kbd>g</kbd> then <kbd>{k}</kbd></td><td>{label}, in the cluster on screen</td></tr>}</For>
            </tbody>
          </table>
        </Drawer>
      </Show>
    </div>
    </Show>
  );
}
