import { useLinkState } from '@solidjs/router';
import type { JSX } from '@solidjs/web';
import { Errored, For, Loading } from 'solid-js';

/** Anchor with an `active` class; `end` limits it to the exact path. */
export function Link(props: { href: string; end?: boolean; children: JSX.Element }) {
  const link = useLinkState(() => props.href, { end: props.end });
  return <a href={props.href} class={{ active: link.active() }}>{props.children}</a>;
}

export function Page(props: { crumbs?: JSX.Element; title: JSX.Element; actions?: JSX.Element; children: JSX.Element }) {
  return (
    <>
      <div class="head">
        <div>
          <div class="crumbs">{props.crumbs}</div>
          <h1>{props.title}</h1>
        </div>
        <div>{props.actions}</div>
      </div>
      {props.children}
    </>
  );
}

/** Boundary for async reads below it: loading line first, error notice on failure. */
export function Load(props: { children: JSX.Element }) {
  return (
    <Errored fallback={(err) => <div class="notice danger">{String((err() as Error)?.message ?? err())}</div>}>
      <Loading fallback={<div class="meta">Loading…</div>}>{props.children}</Loading>
    </Errored>
  );
}

export function Tabs(props: { base: string; items: [path: string, label: string][] }) {
  return (
    <div class="tabs">
      <For each={props.items}>{([path, label]) => <Link href={props.base + (path && '/' + path)} end>{label}</Link>}</For>
    </div>
  );
}

export function Stat(props: { label: string; value: JSX.Element }) {
  return (
    <div class="stat">
      <div class="meta">{props.label}</div>
      <div class="v">{props.value}</div>
    </div>
  );
}

export type Status = 'running' | 'success' | 'warning' | 'danger' | 'neutral';
export function Mark(props: { status?: Status; children: JSX.Element }) {
  return <span class={['mark', props.status]}>{props.children}</span>;
}

export function Empty(props: { children: JSX.Element }) {
  return <div class="empty">{props.children}</div>;
}

export const num = (n: number | null | undefined) => (n == null ? '–' : n.toLocaleString('en-US'));

export function time(ms: number) {
  const d = new Date(ms);
  const p = (n: number, w = 2) => String(n).padStart(w, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`;
}
