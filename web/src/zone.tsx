import { createSignal } from 'solid-js';

const KEY = 'ottla.zone';
/** Times are shown and typed in UTC unless the user picked the browser's zone; kept in this browser. */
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
export function time(ms: number) {
  const d = new Date(ms);
  return utc() ? d.toISOString() : new Date(ms - d.getTimezoneOffset() * 60_000).toISOString().slice(0, -1) + offset(d);
}

/** The instant a `datetime-local` value names in the chosen zone; NaN when it is empty. */
const instant = (wall: string) => (wall ? new Date(utc() ? wall + 'Z' : wall).getTime() : NaN);

/** An absolute time (ISO 8601 with a zone) as a `datetime-local` value in the chosen zone. */
export const wall = (iso: string) => (iso ? time(Date.parse(iso)).slice(0, 19) : '');

/** A time from a URL as absolute ISO 8601; one with no zone (older links) is UTC. Empty stays empty. */
export function absolute(s: string) {
  const ms = Date.parse(/(Z|[+-]\d\d:\d\d)$/i.test(s) ? s : s + 'Z');
  return Number.isNaN(ms) ? '' : new Date(ms).toISOString();
}

/** Typed in the chosen zone, held as an absolute time, so switching zones never changes what was entered. */
export function TimeInput(props: { value: string; onChange: (iso: string) => void; label?: string; required?: boolean }) {
  return (
    <input
      type="datetime-local"
      step="1"
      aria-label={props.label}
      required={props.required}
      title={zone()}
      value={wall(props.value)}
      onInput={(e) => props.onChange(e.currentTarget.value ? new Date(instant(e.currentTarget.value)).toISOString() : '')}
    />
  );
}
