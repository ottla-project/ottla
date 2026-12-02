import { useLocation } from '@solidjs/router';
import { Empty, Page } from '../ui';

// Screens from screens.md that are not built yet, with their plan.md step.
const STEP: Record<string, [title: string, step: number]> = {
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
