import { useLocation } from '@solidjs/router';
import { Empty, Page } from '../ui';

// Screens from screens.md that are not built yet, with their plan.md step.
const STEP: Record<string, [title: string, step: number]> = {
  schemas: ['Schemas', 4], connect: ['Kafka Connect', 6], ksql: ['ksqlDB', 6],
  acls: ['ACLs', 5], quotas: ['Quotas', 5], metrics: ['Metrics', 6], settings: ['Settings', 7],
};

export function Planned() {
  const loc = useLocation();
  const hit = () => STEP[loc.pathname.split('/').find((s) => s in STEP) ?? ''];
  return (
    <Page title={hit()?.[0] ?? 'Not found'}>
      <Empty>{hit() ? `Not built yet. Planned for step ${hit()[1]}.` : 'No such page.'}</Empty>
    </Page>
  );
}
