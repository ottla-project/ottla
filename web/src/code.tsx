import { createEffect, createMemo, createSignal, For, Show } from 'solid-js';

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
const errors = marks && new Highlight();
if (errors) CSS.highlights.set('syn-error', errors);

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
          // Indentation comes back with the style of the token before it.
          return kind && t.content.trim() ? [[t.offset, t.offset + t.content.length, kind]] : [];
        }),
      );
  })().catch(() => undefined));

/** Maps an offset in the tokenized text, and the line it is on, to a place in the DOM; nothing for text that stays uncolored. */
type Locate = (offset: number, line: number) => [Node, number] | undefined;

/** Colors `text` where it sits in the DOM. `locate` is asked once the lexers are in; the result takes the colors off again. */
function paint(text: string, lang: Lang | undefined, locate: () => Locate) {
  if (!marks || !lang || text.length > MAX) return () => {};
  const made: [Highlight, Range][] = [];
  let live = true;
  tokenizer().then((tokens) => {
    if (!live || !tokens) return;
    const at = locate();
    tokens(text, lang).forEach((runs, i) => {
      for (const [start, end, kind] of runs) mark(marks[kind], at(start, i), at(end, i), made);
    });
  });
  return () => {
    live = false;
    for (const [h, r] of made) h.delete(r);
  };
}

function mark(h: Highlight, from: [Node, number] | undefined, to: [Node, number] | undefined, made: [Highlight, Range][]) {
  if (!from || !to) return;
  const r = new Range();
  r.setStart(...from);
  r.setEnd(...to);
  h.add(r);
  made.push([h, r]);
}

/** Code in a `<pre>`, colored when `lang` is given. With `ops` (a line diff) only the unchanged lines are colored: changed ones keep the diff colors. */
export function Code(props: { text?: string; ops?: [op: string, line: string][]; lang?: Lang }) {
  let el!: HTMLPreElement;
  const text = () => props.ops?.map((o) => o[1]).join('\n') ?? props.text ?? '';
  createEffect(
    () => [text(), props.lang, props.ops] as const,
    ([text, lang, ops]) =>
      paint(text, lang, () => {
        if (!ops) return (o) => (el.firstChild ? [el.firstChild, o] : undefined);
        let next = 0;
        const starts = ops.map(([, line]) => (next += line.length + 1) - line.length - 1);
        // A diff line is its own text node, behind the two characters of "op ".
        return (o, i) => {
          const node = ops[i][0] === ' ' && el.children[i]?.firstChild;
          return node ? [node, o - starts[i] + 2] : undefined;
        };
      }),
  );
  return (
    <pre ref={(e) => (el = e)}>
      <Show when={props.ops} fallback={text()}>
        <For each={props.ops}>{([op, line]) => <div class={{ add: op === '+', del: op === '-' }}>{op + ' ' + line}</div>}</For>
      </Show>
    </pre>
  );
}

/** What is wrong with the text of a `CodeInput`, and the range to underline when it is known. */
export type Problem = { message: string; at?: [start: number, end: number] };

/**
 * The text of an editable element and the caret's offset in it. A typed line break is a "\n" in the text,
 * but text inserted in one go can arrive as a `<div>` per line, an empty line being `<div><br></div>`.
 */
/** A line break at the very end shows only with another after it, which browsers add (each its own way). */
const shown = (text: string) => (text.endsWith('\n') ? text + '\n' : text);

function read(el: HTMLElement) {
  const sel = getSelection();
  let text = '';
  let caret: number | undefined;
  const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    if (n.nodeName === 'DIV' ? n !== el.firstChild : n.nodeName === 'BR' && n.parentNode!.childNodes.length > 1) text += '\n';
    if (n === sel?.focusNode) caret = text.length + (n instanceof Text ? sel.focusOffset : 0);
    if (n instanceof Text) text += n.data;
  }
  return { text, caret: caret ?? text.length };
}

const STRING = /"(?:[^"\\\x00-\x1f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"/y;
const ATOM = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null/y;

/** Where `s` stops being JSON: engines word the error differently and V8 often leaves the position out. */
function jsonErrorAt(s: string) {
  let i = 0;
  const space = () => {
    while (i < s.length && ' \t\n\r'.includes(s[i])) i++;
  };
  const take = (re: RegExp) => {
    re.lastIndex = i;
    if (!re.test(s)) throw i;
    i = re.lastIndex;
  };
  const expect = (c: string) => {
    if (s[i++] !== c) throw i - 1;
  };
  const value = () => {
    space();
    if (s[i] !== '{' && s[i] !== '[') return take(s[i] === '"' ? STRING : ATOM);
    const close = s[i++] === '{' ? '}' : ']';
    space();
    if (s[i] === close) return void i++;
    for (;;) {
      if (close === '}') space(), take(STRING), space(), expect(':');
      value();
      space();
      if (s[i] === close) return void i++;
      expect(',');
    }
  };
  try {
    value();
    space();
    return i;
  } catch (e) {
    if (typeof e !== 'number') throw e;
    return e;
  }
}

/** Why `text` is not JSON, and the character at fault. Blank text is left to `required`. */
export function jsonProblem(text: string): Problem | undefined {
  if (!text.trim()) return;
  try {
    JSON.parse(text);
  } catch (e) {
    // An error at the end of the input has no character of its own.
    const start = Math.max(0, Math.min(jsonErrorAt(text), text.length - 1));
    return { message: (e as Error).message, at: [start, start + 1] };
  }
}

/**
 * A multi-line code field: the browser's plain-text editing (paste, undo) with colors painted over it.
 * A hidden textarea carries the value into form validation, so `required` and `problem` hold a submit back;
 * the reason shows under the field from the first refused submit on. The underline is there while typing.
 */
export function CodeInput(props: { label: string; value: string; onInput: (value: string) => void; lang?: Lang; rows?: number; required?: boolean; problem?: Problem; onKeyDown?: (e: KeyboardEvent) => void }) {
  let el!: HTMLDivElement;
  let mirror!: HTMLTextAreaElement;
  const [refused, setRefused] = createSignal(false);
  // Whether the text in the box ends with the extra break that only makes the last one show.
  let pad = false;
  // An emptied box keeps a break of the browser's own.
  const text = (raw: string) => (pad && raw.endsWith('\n') ? raw.slice(0, -1) : raw === '\n' ? '' : raw);
  const write = (value: string) => {
    el.textContent = shown(value);
    pad = value.endsWith('\n');
  };
  const reason = () => (refused() ? props.problem?.message ?? (props.required && !props.value ? 'Required.' : undefined) : undefined);
  createEffect(
    () => [props.value, props.lang, props.problem] as const,
    ([value, lang, problem]) => {
      // Typing already put the text there; writing it again would move the caret.
      if (text(read(el).text) !== value) write(value);
      mirror.setCustomValidity(problem?.message ?? '');
      const at = (o: number): [Node, number] | undefined => (el.firstChild ? [el.firstChild, Math.min(o, value.length)] : undefined);
      const unpaint = paint(value, lang, () => at);
      const made: [Highlight, Range][] = [];
      if (errors && problem?.at) mark(errors, at(problem.at[0]), at(problem.at[1]), made);
      return () => {
        unpaint();
        for (const [h, r] of made) h.delete(r);
      };
    },
  );
  // The colors need the text in one node, so whatever the edit left is put back into one.
  const onInput = () => {
    const { text: raw, caret } = read(el);
    const value = text(raw);
    const at = Math.min(caret, value.length);
    // Each browser leaves the extra break, and the caret beside it, its own way: put both where they belong.
    if (el.childElementCount || el.textContent !== shown(value) || getSelection()?.focusNode === el) {
      write(value);
      getSelection()?.collapse(el.firstChild ?? el, at);
    } else {
      el.normalize();
      pad = value.endsWith('\n');
    }
    props.onInput(value);
  };
  // An edit over a selection that reaches the end replaces the extra break too.
  const onBeforeInput = () => {
    const s = getSelection();
    if (!s?.rangeCount || s.isCollapsed) return;
    const r = s.getRangeAt(0);
    const last = el.lastChild;
    if ((r.endContainer === el && r.endOffset === el.childNodes.length) || (last instanceof Text && r.endContainer === last && r.endOffset === last.length)) pad = false;
  };
  const onKeyDown = (e: KeyboardEvent) => {
    // Breaks are put in here: browsers each add, and place the caret around, the extra break their own way.
    if (e.key === 'Enter' && !e.ctrlKey && !e.metaKey && !e.altKey && !e.isComposing) {
      e.preventDefault();
      const { text: raw, caret } = read(el);
      const value = text(raw);
      const at = Math.min(caret, value.length);
      const next = value.slice(0, at) + '\n' + value.slice(at);
      write(next);
      getSelection()?.collapse(el.firstChild ?? el, at + 1);
      props.onInput(next);
      return;
    }
    if (e.key === 'Tab' && !e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey) {
      e.preventDefault();
      // execCommand keeps the insertion in the undo history.
      document.execCommand('insertText', false, '  ');
    }
    props.onKeyDown?.(e);
  };
  return (
    <div class="code-input">
      <div
        ref={(e) => (el = e)}
        contenteditable="plaintext-only"
        tabindex="0"
        role="textbox"
        aria-multiline="true"
        aria-label={props.label}
        aria-required={props.required ? 'true' : undefined}
        aria-invalid={props.problem ? 'true' : undefined}
        spellcheck={false}
        style={{ height: `calc(${props.rows ?? 4} * 1.45em + 14px)` }}
        onBeforeInput={onBeforeInput}
        onInput={onInput}
        onKeyDown={onKeyDown}
        // Inside a <label> a click would otherwise go to the label's first control.
        onClick={(e) => e.preventDefault()}
      />
      <textarea ref={(e) => (mirror = e)} hidden required={props.required} value={props.value} onInvalid={(e) => (e.preventDefault(), setRefused(true), el.focus())} />
      <Show when={reason()}>{(r) => <div class="meta" role="alert">{r()}</div>}</Show>
    </div>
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
