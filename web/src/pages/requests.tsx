import { createMemo, createSignal, For, Show } from 'solid-js';
import { get, type Me, post } from '../api';
import type { ChangeRequest } from '../api.gen';
import { Empty, Load, Mark, Notice, Page, time, useReload, useTask } from '../ui';

const TONE = { pending: 'warning', applying: 'warning', applied: 'success', failed: 'danger', rejected: 'neutral', withdrawn: 'neutral' } as const;

/** Changes people asked for because they may not make them. Approving makes the call as the approver. */
export function Requests() {
  const [version, reload] = useReload();
  const list = createMemo(() => (version(), get<ChangeRequest[]>('/requests')));
  const me = createMemo(() => get<Me>('/auth/me'));
  const [open, setOpen] = createSignal(false);
  const task = useTask();
  const decide = (r: ChangeRequest, what: 'approve' | 'reject') => task.run(() => post(`/requests/${r.id}/${what}`).finally(reload));
  const shown = () => list().filter((r) => open() || r.status === 'pending');
  return (
    <Page title="Change requests">
      <div class="row">
        <span class="meta">A change someone may not make themselves waits here for someone who may. Kept in memory: a restart clears the list.</span>
        <span class="grow" />
        <label class="check"><input type="checkbox" checked={open()} onChange={(e) => setOpen(e.currentTarget.checked)} />Show decided</label>
      </div>
      <Notice error={task.error()} />
      <Load>
        <Show when={shown().length} fallback={<Empty>No requests are waiting.</Empty>}>
          <table>
            <thead><tr><th>Asked</th><th>By</th><th>Change</th><th>Reason</th><th>Status</th><th style={{ width: '1%' }} /></tr></thead>
            <tbody>
              <For each={shown()}>
                {(r) => (
                  <tr>
                    <td>{time(r.ts * 1000)}</td>
                    <td>{r.user}</td>
                    <td>
                      <div class="meta">Cluster {r.cluster}</div>
                      <div class="mono" style={{ 'overflow-wrap': 'anywhere' }}>{r.method} {r.path}</div>
                      <Show when={r.body != null}><pre style={{ 'max-width': '520px', 'white-space': 'pre-wrap', 'overflow-wrap': 'anywhere', margin: 0 }}>{JSON.stringify(r.body, null, 2)}</pre></Show>
                    </td>
                    <td>{r.reason}</td>
                    <td>
                      <Mark status={TONE[r.status]}>{r.status}</Mark>
                      <Show when={r.decidedBy}><div class="meta">by {r.decidedBy}</div></Show>
                      <Show when={r.note}><div class="meta">{r.note}</div></Show>
                    </td>
                    <td>
                      <Show when={r.status === 'pending'}>
                        <div class="row" style={{ margin: 0, 'flex-wrap': 'nowrap' }}>
                          <Show when={r.user !== me().user} fallback={<button disabled={task.busy()} onClick={() => decide(r, 'reject')}>Withdraw</button>}>
                            <button class="primary" disabled={task.busy()} aria-label={`Approve request ${r.id}`} onClick={() => decide(r, 'approve')}>Approve</button>
                            <button disabled={task.busy()} aria-label={`Reject request ${r.id}`} onClick={() => decide(r, 'reject')}>Reject</button>
                          </Show>
                        </div>
                      </Show>
                    </td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Load>
    </Page>
  );
}
