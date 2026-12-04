import { createEffect, createMemo, For, Show } from 'solid-js';

export type Lang = 'json' | 'toml' | 'proto' | 'sql';
const KINDS = ['string', 'number', 'keyword', 'comment'] as const;
type Kind = (typeof KINDS)[number];
/** A colored run; offsets are UTF-16 units from the start of the text. */
type Run = [start: number, end: number, kind: Kind];

/** Lexer token names (`string-special`, `keyword-import`, …) folded into the four `--syn-*` colors; the rest stays ink. */
const kindOf = (name: string): Kind | undefined =>
  /^string/.test(name) ? 'string' : /^(number|boolean|constant)/.test(name) ? 'number' : /^(keyword|type-builtin)/.test(name) ? 'keyword' : /^comment/.test(name) ? 'comment' : undefined;

/** One registry entry per color (`::highlight(syn-*)` in app.css); absent where the browser has no Custom Highlight API. */
const marks = typeof Highlight === 'function' && CSS.highlights ? Object.fromEntries(KINDS.map((k) => [k, new Highlight()])) as Record<Kind, Highlight> : undefined;
if (marks) for (const k of KINDS) CSS.highlights.set('syn-' + k, marks[k]);

/** Past this the ranges cost more than the color is worth. */
const MAX = 200_000;

let loading: Promise<((text: string, lang: Lang) => Run[][]) | undefined> | undefined;
/** The lexers load on first use; a failure leaves code uncolored. */
const tokenizer = () =>
  (loading ??= (async () => {
    const [{ createHighlighter }, ...langs] = await Promise.all([
      import('@pierre/highlights/core'),
      import('@pierre/highlights/langs/json'),
      import('@pierre/highlights/langs/toml'),
      import('@pierre/highlights/langs/proto'),
      import('@pierre/highlights/langs/sql'),
    ]);
    // With `cssVariables` a token's color is `var(--hls-<token name>)`, which is how the name gets out.
    const theme = { name: 'syn', appearance: 'light', style: {}, cssVariables: true as const };
    const h = await createHighlighter({ langs: langs.map((m) => m.default), themes: [theme] });
    return (text: string, lang: Lang) =>
      h.codeToTokens(text, { lang, theme }).tokens.map((line) =>
        line.flatMap((t): Run[] => {
          const kind = kindOf(t.color?.slice('var(--hls-'.length, -1) ?? '');
          return kind ? [[t.offset, t.offset + t.content.length, kind]] : [];
        }),
      );
  })().catch(() => undefined));

/** Code in a `<pre>`, colored when `lang` is given. With `ops` (a line diff) only the unchanged lines are colored: changed ones keep the diff colors. */
export function Code(props: { text?: string; ops?: [op: string, line: string][]; lang?: Lang }) {
  let el!: HTMLPreElement;
  const text = () => props.ops?.map((o) => o[1]).join('\n') ?? props.text ?? '';
  createEffect(
    () => [text(), props.lang, props.ops] as const,
    ([text, lang, ops]) => {
      if (!marks || !lang || text.length > MAX) return;
      const made: [Kind, Range][] = [];
      let live = true;
      tokenizer().then((tokens) => {
        if (!live || !tokens) return;
        let lineStart = 0;
        tokens(text, lang).forEach((runs, i) => {
          // A diff line is its own text node, behind the two characters of "op ".
          const node = ops ? el.children[i]?.firstChild : el.firstChild;
          const shift = ops ? 2 - lineStart : 0;
          if (ops) lineStart += ops[i][1].length + 1;
          if (!node || (ops && ops[i][0] !== ' ')) return;
          for (const [start, end, kind] of runs) {
            const r = new Range();
            r.setStart(node, start + shift);
            r.setEnd(node, end + shift);
            marks[kind].add(r);
            made.push([kind, r]);
          }
        });
      });
      return () => {
        live = false;
        for (const [kind, r] of made) marks[kind].delete(r);
      };
    },
  );
  return (
    <pre ref={(e) => (el = e)}>
      <Show when={props.ops} fallback={text()}>
        <For each={props.ops}>{([op, line]) => <div class={{ add: op === '+', del: op === '-' }}>{op + ' ' + line}</div>}</For>
      </Show>
    </pre>
  );
}

/** Text that may be JSON: indented and colored when it parses, as it is otherwise. */
export function Json(props: { text: string | null }) {
  const view = createMemo((): [string, Lang?] => {
    if (props.text == null) return ['null'];
    try {
      return [JSON.stringify(JSON.parse(props.text), null, 2), 'json'];
    } catch {
      return [props.text];
    }
  });
  return <Code text={view()[0]} lang={view()[1]} />;
}
