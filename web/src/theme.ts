import { createSignal } from 'solid-js';

/** `auto` follows the system. */
export type Theme = 'auto' | 'light' | 'dark';

const KEY = 'ottla.theme';
const system = window.matchMedia('(prefers-color-scheme: dark)');
const [theme, set] = createSignal<Theme>((localStorage.getItem(KEY) as Theme | null) ?? 'auto');

// Takes the value: a signal read right after its setter still gives the old one.
const apply = (t: Theme) => {
  document.documentElement.dataset.theme = t === 'auto' ? (system.matches ? 'dark' : 'light') : t;
};
apply(theme());
system.addEventListener('change', () => apply(theme()));

export { theme };

/** auto → light → dark → auto */
export function nextTheme() {
  const next: Theme = theme() === 'auto' ? 'light' : theme() === 'light' ? 'dark' : 'auto';
  set(next);
  if (next === 'auto') localStorage.removeItem(KEY);
  else localStorage.setItem(KEY, next);
  apply(next);
}
