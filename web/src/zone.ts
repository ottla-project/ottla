import { createSignal } from 'solid-js';

const KEY = 'ottla.zone';
/** Whether times are shown and typed in UTC; otherwise in the browser's zone. */
const [utc, set] = createSignal(localStorage.getItem(KEY) !== 'local');

export function toggleZone() {
  const next = !utc();
  set(next);
  localStorage.setItem(KEY, next ? 'utc' : 'local');
}

const p = (n: number) => String(n).padStart(2, '0');

/** The browser's offset from UTC at that instant, as `+09:00`. */
function offset(d: Date) {
  const m = -d.getTimezoneOffset();
  return (m < 0 ? '-' : '+') + p(Math.floor(Math.abs(m) / 60)) + ':' + p(Math.abs(m) % 60);
}

/** `UTC`, or the browser's current offset. */
export const zone = () => (utc() ? 'UTC' : offset(new Date()));

/** ISO 8601 in the chosen zone: `2026-12-04T12:41:48.643Z` or `2026-12-04T21:41:48.643+09:00`. */
export function time(ms: number, inUtc = utc()) {
  const d = new Date(ms);
  return inUtc ? d.toISOString() : new Date(ms - d.getTimezoneOffset() * 60_000).toISOString().slice(0, -1) + offset(d);
}

/** The same instant in the zone that is not chosen, for a tooltip. */
export const otherTime = (ms: number) => time(ms, !utc());

/** The instant a `datetime-local` value names in the chosen zone; NaN when it is empty. */
export const instant = (wall: string) => (wall ? new Date(utc() ? wall + 'Z' : wall).getTime() : NaN);
