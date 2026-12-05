import { useParams } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import type { Graph } from '../api.gen';
import { enc, get } from '../api';
import { LineChart, type Point } from '../chart';
import { Empty, Load, num, Page, Stat } from '../ui';

type Sample = { ts: number; brokers: number; topics: number; partitions: number; outOfSyncReplicas: number; offlinePartitions: number; endOffsets: number; groups: number; lag: number; bytesInPerSec?: number; bytesOutPerSec?: number };

export function Metrics() {
  const params = useParams();
  const h = createMemo(() => get<{ intervalSecs: number; samples: Sample[] }>(`/clusters/${enc(params.c!)}/history`));
  const [minutes, setMinutes] = createSignal(60);
  const graphs = createMemo(() => get<Graph[]>(`/clusters/${enc(params.c!)}/graphs`, { minutes: minutes() }));
  const last = () => h().samples[h().samples.length - 1];
  const series = (f: (s: Sample) => number): Point[] => h().samples.map((s) => ({ ts: s.ts, v: f(s) }));
  const rate = (): Point[] => h().samples.slice(1).map((s, i) => ({ ts: s.ts, v: Math.max(0, s.endOffsets - h().samples[i].endOffsets) / Math.max(1, (s.ts - h().samples[i].ts) / 1000) }));
  return (
    <Page crumbs={params.c} title="Metrics">
      <Load>
        <Show when={h().intervalSecs} fallback={<Empty>The stats scheduler is off (stats.interval_secs = 0).</Empty>}>
          <Show when={last()} fallback={<Empty>Collecting the first sample…</Empty>}>
            {(s) => (
              <div class="stats">
                <Stat label="Brokers" value={num(s().brokers)} />
                <Stat label="Topics" value={num(s().topics)} />
                <Stat label="Partitions" value={num(s().partitions)} />
                <Stat label="Out of sync" value={num(s().outOfSyncReplicas)} />
                <Stat label="Offline" value={num(s().offlinePartitions)} />
                <Stat label="Consumer lag" value={num(s().lag)} />
              </div>
            )}
          </Show>
          <div class="charts">
            <LineChart title="Messages in per second" unit="/s" points={rate()} />
            <Show when={h().samples.some((s) => s.bytesInPerSec != null || s.bytesOutPerSec != null)}>
              <LineChart title="Bytes in per second" unit=" B/s" points={series((s) => s.bytesInPerSec ?? 0)} />
              <LineChart title="Bytes out per second" unit=" B/s" points={series((s) => s.bytesOutPerSec ?? 0)} />
            </Show>
            <LineChart title="Total consumer lag" points={series((s) => s.lag)} />
            <LineChart title="Out-of-sync replicas" points={series((s) => s.outOfSyncReplicas)} />
            <LineChart title="Offline partitions" points={series((s) => s.offlinePartitions)} />
            <LineChart title="Partitions" points={series((s) => s.partitions)} />
            <LineChart title="Consumer groups" points={series((s) => s.groups)} />
          </div>
          <div class="meta">Sampled every {h().intervalSecs} s, kept in memory for up to 1,440 samples. Prometheus can scrape <a href="/metrics">/metrics</a> for per-topic and per-group series.</div>
        </Show>
      </Load>
      <Load>
        <Show when={graphs().length}>
          <div class="row" style={{ 'margin-top': '20px' }}>
            <h2 style={{ margin: 0 }}>From Prometheus</h2>
            <span class="grow" />
            <select aria-label="Range" value={String(minutes())} onChange={(e) => setMinutes(Number(e.currentTarget.value))}>
              <For each={[[15, '15 minutes'], [60, '1 hour'], [360, '6 hours'], [1440, '1 day'], [10080, '7 days']] as [number, string][]}>{([m, l]) => <option value={String(m)}>Last {l}</option>}</For>
            </select>
          </div>
          <For each={graphs()}>
            {(g) => (
              <Show when={!g.error} fallback={<div class="notice danger">{g.title}: {g.error}</div>}>
                <Show when={g.series.length} fallback={<div class="meta">{g.title}: the query returned no series.</div>}>
                  <div class="charts">
                    <For each={g.series}>{(s) => <LineChart title={g.title + (s.labels ? ' · ' + s.labels : '')} unit={g.unit ?? undefined} points={s.points} />}</For>
                  </div>
                </Show>
              </Show>
            )}
          </For>
        </Show>
      </Load>
    </Page>
  );
}
