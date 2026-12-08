import type { JSX } from '@solidjs/web';
import { For } from 'solid-js';

type Block = { kind: 'h'; level: number; text: string } | { kind: 'p' | 'quote'; text: string } | { kind: 'code'; text: string } | { kind: 'ul' | 'ol'; items: string[] } | { kind: 'table'; rows: string[][] } | { kind: 'hr' };

/** The blocks of a Markdown document: headings, paragraphs, lists, quotes, fenced code, pipe tables and rules. */
export function blocks(text: string): Block[] {
  const out: Block[] = [];
  const lines = text.replace(/\r\n?/g, '\n').split('\n');
  const cells = (l: string) => l.trim().replace(/^\||\|$/g, '').split('|').map((c) => c.trim());
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i];
    const take = (ok: (s: string) => boolean, strip: (s: string) => string) => {
      const got = [strip(l)];
      while (i + 1 < lines.length && ok(lines[i + 1])) got.push(strip(lines[++i]));
      return got;
    };
    const h = /^(#{1,6})\s+(.*)$/.exec(l);
    if (!l.trim()) continue;
    if (l.startsWith('```')) {
      const body: string[] = [];
      while (++i < lines.length && !lines[i].startsWith('```')) body.push(lines[i]);
      out.push({ kind: 'code', text: body.join('\n') });
    } else if (h) out.push({ kind: 'h', level: h[1].length, text: h[2] });
    else if (/^(-{3,}|\*{3,})\s*$/.test(l)) out.push({ kind: 'hr' });
    else if (/^\s*[-*+]\s+/.test(l)) out.push({ kind: 'ul', items: take((s) => /^\s*[-*+]\s+/.test(s), (s) => s.replace(/^\s*[-*+]\s+/, '')) });
    else if (/^\s*\d+[.)]\s+/.test(l)) out.push({ kind: 'ol', items: take((s) => /^\s*\d+[.)]\s+/.test(s), (s) => s.replace(/^\s*\d+[.)]\s+/, '')) });
    else if (l.startsWith('>')) out.push({ kind: 'quote', text: take((s) => s.startsWith('>'), (s) => s.replace(/^>\s?/, '')).join(' ') });
    else if (l.includes('|') && /^\s*\|?[\s:|-]+\|[\s:|-]*$/.test(lines[i + 1] ?? '')) {
      const head = cells(l);
      i++;
      out.push({ kind: 'table', rows: [head, ...take((s) => s.includes('|'), (s) => s).slice(1).map(cells)] });
    } else out.push({ kind: 'p', text: take((s) => !!s.trim() && !/^(#{1,6}\s|```|>|\s*[-*+]\s|\s*\d+[.)]\s)/.test(s), (s) => s.trim()).join(' ') });
  }
  return out;
}

/** Code, bold, emphasis and links. Only http(s), mailto and site-relative links become links; with `local`, only the last, and another is shown with where it goes. */
function marks(text: string, local: boolean): JSX.Element[] {
  const out: JSX.Element[] = [];
  const re = /`([^`]+)`|\*\*([^*]+)\*\*|\*([^*]+)\*|\[([^\]]+)\]\(([^)\s]+)\)/g;
  let at = 0;
  for (let m = re.exec(text); m; m = re.exec(text)) {
    if (m.index > at) out.push(text.slice(at, m.index));
    if (m[1] != null) out.push(<code>{m[1]}</code>);
    else if (m[2] != null) out.push(<strong>{m[2]}</strong>);
    else if (m[3] != null) out.push(<em>{m[3]}</em>);
    else if (/^\/(?![/\\])/.test(m[5]) || (!local && /^(https?:\/\/|mailto:)/.test(m[5]))) out.push(<a href={m[5]} rel="noreferrer">{m[4]}</a>);
    else if (local) out.push(`${m[4]} (${m[5]})`);
    else out.push(m[0]);
    at = m.index + m[0].length;
  }
  if (at < text.length) out.push(text.slice(at));
  return out;
}

/** Markdown as elements; nothing in the text is ever treated as HTML. */
export function Markdown(props: { text: string; local?: boolean }) {
  const inline = (text: string) => marks(text, !!props.local);
  const heading = (b: { level: number; text: string }) => (b.level === 1 ? <h2>{inline(b.text)}</h2> : b.level === 2 ? <h3>{inline(b.text)}</h3> : <h4>{inline(b.text)}</h4>);
  return (
    <div class="doc">
      <For each={blocks(props.text)}>
        {(b) =>
          b.kind === 'h' ? heading(b)
          : b.kind === 'code' ? <pre>{b.text}</pre>
          : b.kind === 'hr' ? <hr />
          : b.kind === 'quote' ? <blockquote>{inline(b.text)}</blockquote>
          : 'items' in b ? (b.kind === 'ul' ? <ul><For each={b.items}>{(x) => <li>{inline(x)}</li>}</For></ul> : <ol><For each={b.items}>{(x) => <li>{inline(x)}</li>}</For></ol>)
          : b.kind === 'table' ? (
            <table>
              <thead><tr><For each={b.rows[0]}>{(c) => <th>{inline(c)}</th>}</For></tr></thead>
              <tbody><For each={b.rows.slice(1)}>{(r) => <tr><For each={r}>{(c) => <td>{inline(c)}</td>}</For></tr>}</For></tbody>
            </table>
          ) : <p>{inline(b.text)}</p>
        }
      </For>
    </div>
  );
}
