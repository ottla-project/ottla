import { useParams } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { enc, get, type Group, type GroupDetail } from '../api';
import { Empty, Load, Mark, num, Page, Stat, type Status, Tabs } from '../ui';

const STATE: Record<string, Status> = {
  Stable: 'success', Empty: 'neutral', Dead: 'neutral',
  PreparingRebalance: 'running', CompletingRebalance: 'running', Assigning: 'running', Reconciling: 'running',
};

function State(props: { state: string | null }) {
  return <Mark status={STATE[props.state ?? ''] ?? 'neutral'}>{props.state ?? 'Unknown'}</Mark>;
}

export function Groups() {
  const params = useParams();
  const groups = createMemo(() => get<Group[]>(`/clusters/${enc(params.c!)}/groups`));
  return (
    <Page crumbs={params.c} title="Consumer groups">
      <Load>
        <Show when={groups().length} fallback={<Empty>No consumer groups. They appear when a client joins one.</Empty>}>
          <table>
            <thead><tr><th>Group</th><th>Type</th><th>State</th><th class="num">Coordinator</th></tr></thead>
            <tbody>
              <For each={groups()}>
                {(g) => (
                  <tr>
                    <td><a href={`/c/${enc(params.c!)}/groups/${enc(g.id)}`}>{g.id}</a></td>
                    <td><Mark>{g.groupType ?? 'unknown'}</Mark></td>
                    <td><State state={g.state} /></td>
                    <td class="num">{g.coordinator}</td>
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

function Offsets(props: { c: string; g: GroupDetail }) {
  const share = () => props.g.groupType === 'share';
  return (
    <Show when={props.g.offsets.length} fallback={<Empty>No committed offsets. They appear after the group commits.</Empty>}>
      <table>
        <thead>
          <tr>
            <th>Topic</th><th class="num">Partition</th><th class="num">{share() ? 'Start offset' : 'Committed'}</th>
            <th class="num">End offset</th><th class="num">Lag</th><th>Member</th>
          </tr>
        </thead>
        <tbody>
          <For each={props.g.offsets}>
            {(o) => (
              <tr>
                <td><a href={`/c/${enc(props.c)}/topics/${enc(o.topic)}`}>{o.topic}</a></td>
                <td class="num">{o.partition}</td>
                <td class="num">{num(o.offset)}</td>
                <td class="num">{num(o.endOffset)}</td>
                <td class="num">{num(o.lag)}</td>
                <td class="mono">{o.memberId ?? '–'}</td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </Show>
  );
}

function Members(props: { g: GroupDetail }) {
  return (
    <Show when={props.g.membersKnown} fallback={<Empty>Members of {props.g.groupType} groups cannot be listed yet.</Empty>}>
      <Show when={props.g.members.length} fallback={<Empty>No active members. The group is empty.</Empty>}>
        <table>
          <thead><tr><th>Member ID</th><th>Client ID</th><th>Host</th><th>Assigned partitions</th></tr></thead>
          <tbody>
            <For each={props.g.members}>
              {(m) => (
                <tr>
                  <td class="mono">{m.memberId}</td>
                  <td>{m.clientId}</td>
                  <td class="mono">{m.host}</td>
                  <td class="mono">{m.assignments.map((a) => `${a.topic}[${a.partitions.join(',')}]`).join(' ') || '–'}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Show>
    </Show>
  );
}

export function GroupPage() {
  const params = useParams();
  const base = () => `/c/${enc(params.c!)}/groups`;
  const group = createMemo(() => get<GroupDetail>(`/clusters/${enc(params.c!)}/groups/${enc(params.id!)}`));
  const lag = () => group().offsets.reduce((a, o) => a + (o.lag ?? 0), 0);
  return (
    <Page crumbs={<a href={base()}>Consumer groups</a>} title={params.id}>
      <Load>
        <div class="stats">
          <Stat label="State" value={<State state={group().state} />} />
          <Stat label="Type" value={group().groupType ?? 'unknown'} />
          <Stat label="Members" value={group().membersKnown ? num(group().members.length) : '–'} />
          <Stat label="Total lag" value={num(lag())} />
          <Stat label="Coordinator" value={group().coordinator} />
        </div>
        <Tabs base={base() + '/' + enc(params.id!)} items={[['', 'Offsets & lag'], ['members', 'Members']]} />
        <Show when={params.tab === 'members'} fallback={<Offsets c={params.c!} g={group()} />}>
          <Members g={group()} />
        </Show>
      </Load>
    </Page>
  );
}
