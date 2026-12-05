import type { RouterHistory } from '@solidjs/router';

/** The path the server is mounted under, from the page's `<base>`: '' at the root, else `/prefix`. */
export const BASE = (document.querySelector('base')?.getAttribute('href') ?? '/').replace(/\/+$/, '');

/** A browser path as the app's routes know it. */
export function strip(path: string) {
  if (!BASE || !(path === BASE || path.startsWith(BASE + '/') || path.startsWith(BASE + '?') || path.startsWith(BASE + '#'))) return path;
  const rest = path.slice(BASE.length);
  return rest.startsWith('/') ? rest : '/' + rest;
}

/**
 * Browser history that hides the prefix: routes, `navigate` and `useLocation` stay as at the root.
 * Undefined at the root, where the router's own will do.
 */
export function history(): RouterHistory | undefined {
  if (!BASE) return undefined;
  const h = window.history;
  return {
    get: () => ({ value: strip(location.pathname) + location.search + location.hash, state: h.state }),
    set({ value, replace, scroll, state }) {
      if (replace) h.replaceState(state, '', BASE + value);
      else h.pushState(state, '', BASE + value);
      if (scroll) window.scrollTo(0, 0);
    },
    init(notify) {
      const changed = () => notify();
      window.addEventListener('popstate', changed);
      return () => window.removeEventListener('popstate', changed);
    },
    utils: { go: (delta) => h.go(delta), parsePath: strip, renderPath: (p) => BASE + p },
  };
}

// The app writes links from the root (`/c/...`). Under a prefix every such href gets it, as it is set,
// so that copying a link or opening it in a new tab works like a click.
if (BASE) {
  const fix = (a: Element) => {
    const href = a.getAttribute('href');
    if (href?.startsWith('/') && !href.startsWith('//') && href !== BASE && !href.startsWith(BASE + '/')) a.setAttribute('href', BASE + href);
  };
  const seen = (ms: MutationRecord[]) => {
    for (const m of ms) {
      if (m.type === 'attributes') fix(m.target as Element);
      else
        for (const n of m.addedNodes)
          if (n instanceof Element) {
            if (n.matches('a[href]')) fix(n);
            n.querySelectorAll('a[href]').forEach(fix);
          }
    }
  };
  new MutationObserver(seen).observe(document.documentElement, { subtree: true, childList: true, attributes: true, attributeFilter: ['href'] });
}
