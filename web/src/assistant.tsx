import { createSignal, For, Show } from 'solid-js';
import { post } from './api';
import { Markdown } from './markdown';
import { Drawer, Notice, useTask } from './ui';

type Turn = { role: 'user' | 'assistant'; content: string; tools?: string[] };

/** A conversation with the assistant; it lasts as long as the page. */
const [turns, setTurns] = createSignal<Turn[]>([]);

export function Assistant(props: { cluster?: string; model?: string; onClose: () => void }) {
  const [draft, setDraft] = createSignal('');
  const task = useTask();
  const ask = (e: SubmitEvent) => {
    e.preventDefault();
    const content = draft().trim();
    if (!content || task.busy()) return;
    const asked: Turn[] = [...turns(), { role: 'user', content }];
    setTurns(asked);
    setDraft('');
    task.run(async () => {
      const a = await post<{ reply: string; tools: string[] }>('/assistant', { cluster: props.cluster, messages: asked.map(({ role, content }) => ({ role, content })) });
      setTurns([...asked, { role: 'assistant', content: a.reply, tools: a.tools }]);
    });
  };
  return (
    <Drawer title="Assistant" onClose={props.onClose}>
      <p class="meta">Questions go to {props.model ?? 'the model'} together with what it looks up to answer them: topics, groups, schemas and records you may see. It only reads.</p>
      <div class="chat" aria-live="polite">
        <For each={turns()}>
          {(t) => (
            <div class={'turn ' + t.role}>
              <Show when={t.role === 'assistant'} fallback={<div>{t.content}</div>}>
                <Markdown text={t.content} local />
                <Show when={t.tools?.length}><div class="meta">Looked at: {[...new Set(t.tools)].join(', ')}</div></Show>
              </Show>
            </div>
          )}
        </For>
        <Show when={task.busy()}><div class="meta">Thinking…</div></Show>
      </div>
      <Notice error={task.error()} />
      <form class="row" onSubmit={ask}>
        <textarea class="grow" rows="3" aria-label="Question" placeholder="Which groups are lagging on orders?" value={draft()} onInput={(e) => setDraft(e.currentTarget.value)}
          onKeyDown={(e) => e.key === 'Enter' && !e.shiftKey && !e.isComposing && (e.preventDefault(), e.currentTarget.form?.requestSubmit())} />
        <button class="primary" type="submit" disabled={task.busy() || !draft().trim()}>Ask</button>
      </form>
      <Show when={turns().length}><div class="row"><button type="button" disabled={task.busy()} onClick={() => setTurns([])}>New conversation</button></div></Show>
    </Drawer>
  );
}
