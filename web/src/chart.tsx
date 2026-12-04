import { createMemo, createSignal, For, Show } from 'solid-js';
import { get } from './api';
import type { Series } from './api.gen';
import { Load, num, time } from './ui';

export type Point = { ts: number; v: number };

/**
 * Growth per second of a counter, as steps: each stretch between two samples holds its average rate,
 * so two samples already draw a line. A drop (a deleted partition, a missed read) counts as none.
 */
export const rate = (points: Point[]): Point[] =>
  points.slice(1).flatMap((p, i) => {
    const v = Math.max(0, p.v - points[i].v) / Math.max(1, (p.ts - points[i].ts) / 1000);
    return [{ ts: points[i].ts, v }, { ts: p.ts, v }];
  });

/** One topic's or group's sampled series; nothing when sampling is off. */
export function SeriesChart(props: { path: string; title: string; unit?: string; rate?: boolean }) {
  const s = createMemo(() => get<Series>(props.path));
  return (
    <Load>
      <Show when={s().intervalSecs}>
        <div class="charts" style={{ 'max-width': '640px' }}>
          <LineChart title={props.title} unit={props.unit} points={props.rate ? rate(s().points) : s().points} />
        </div>
      </Show>
    </Load>
  );
}

const W = 560, H = 150, L = 8, R = 8, T = 16, B = 20;

/** One series over time: a 2px line, a recessive grid, and a crosshair with the value under the pointer. */
export function LineChart(props: { title: string; unit?: string; points: Point[] }) {
  const [at, setAt] = createSignal<number>();
  const xs = () => props.points.map((p) => p.ts);
  const x0 = () => Math.min(...xs());
  const x1 = () => Math.max(...xs());
  const max = () => Math.max(1, ...props.points.map((p) => p.v));
  const x = (ts: number) => L + ((ts - x0()) / Math.max(1, x1() - x0())) * (W - L - R);
  const y = (v: number) => T + (1 - v / max()) * (H - T - B);
  const path = () => props.points.map((p, i) => (i ? 'L' : 'M') + x(p.ts).toFixed(1) + ' ' + y(p.v).toFixed(1)).join('');
  const fmt = (v: number) => (v >= 100 ? num(Math.round(v)) : String(Math.round(v * 10) / 10)) + (props.unit ?? '');
  const move = (e: MouseEvent & { currentTarget: SVGSVGElement }) => {
    const box = e.currentTarget.getBoundingClientRect();
    const px = ((e.clientX - box.left) / box.width) * W;
    let best = 0;
    props.points.forEach((p, i) => Math.abs(x(p.ts) - px) < Math.abs(x(props.points[best].ts) - px) && (best = i));
    setAt(best);
  };
  const hover = () => (at() === undefined ? undefined : props.points[at()!]);
  return (
    <figure class="chart">
      <figcaption>
        <b>{props.title}</b>
        <span class="meta">{hover() ? `${time(hover()!.ts).slice(0, 19)} · ${fmt(hover()!.v)}` : props.points.length ? `now ${fmt(props.points[props.points.length - 1].v)} · max ${fmt(Math.max(...props.points.map((p) => p.v)))}` : ''}</span>
      </figcaption>
      <Show when={props.points.length > 1} fallback={<div class="meta" style={{ padding: '24px 0' }}>Collecting samples…</div>}>
        <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={props.title} onMouseMove={move} onMouseLeave={() => setAt(undefined)}>
          <For each={[0, 0.5, 1]}>{(f) => <line x1={L} x2={W - R} y1={y(max() * f)} y2={y(max() * f)} class="grid" />}</For>
          <text x={L} y={y(max()) - 2} class="tick">{fmt(max())}</text>
          <text x={L} y={H - 5} class="tick">{time(x0()).slice(11, 16)}</text>
          <text x={W - R} y={H - 5} class="tick" text-anchor="end">{time(x1()).slice(11, 16)}</text>
          <path d={path()} class="series" />
          <Show when={hover()}>
            {(p) => (
              <>
                <line x1={x(p().ts)} x2={x(p().ts)} y1={T} y2={H - B} class="cross" />
                <circle cx={x(p().ts)} cy={y(p().v)} r="4" class="dot" />
              </>
            )}
          </Show>
        </svg>
      </Show>
    </figure>
  );
}
