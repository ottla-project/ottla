import './theme';
import { createRouter } from '@solidjs/router';
import { history } from './base';
import { render } from '@solidjs/web';
import './app.css';
import { AclPage } from './pages/acls';
import { Broker, Brokers } from './pages/brokers';
import { Connect, Connector } from './pages/connect';
import { Clusters } from './pages/clusters';
import { GroupPage, Groups } from './pages/groups';
import { Ksql } from './pages/ksql';
import { Metrics } from './pages/metrics';
import { MultiMessages } from './pages/multi';
import { Search } from './pages/search';
import { Settings } from './pages/settings';
import { Login } from './pages/login';
import { Alerts, Audit, Health } from './pages/ops';
import { Requests } from './pages/requests';
import { Overview } from './pages/overview';
import { Quotas } from './pages/quotas';
import { Planned } from './pages/planned';
import { TransactionPage, Transactions } from './pages/transactions';
import { Topic } from './pages/topic';
import { Topics } from './pages/topics';
import { Schema, Schemas } from './pages/schemas';
import { Shell } from './shell';

const Router = createRouter({
  history: history(),
  routes: [
    { path: '/login', component: Login },
    { path: '/', component: Clusters },
    { path: '/c/:c', component: Overview },
    { path: '/c/:c/brokers/:tab?', component: Brokers, matchFilters: { tab: /^~/ } },
    { path: '/c/:c/brokers/:id/:tab?', component: Broker },
    { path: '/c/:c/acls/:tab?', component: AclPage },
    { path: '/c/:c/quotas', component: Quotas },
    { path: '/c/:c/transactions', component: Transactions },
    { path: '/c/:c/transactions/:id', component: TransactionPage },
    { path: '/c/:c/connect/:tab?', component: Connect, matchFilters: { tab: /^~/ } },
    { path: '/c/:c/connect/:connect/:name/:tab?', component: Connector },
    { path: '/c/:c/ksql/:tab?', component: Ksql, matchFilters: { tab: ['streams', 'tables', 'queries'] } },
    { path: '/c/:c/metrics', component: Metrics },
    { path: '/c/:c/search', component: Search },
    { path: '/settings', component: Settings },
    { path: '/alerts', component: Alerts },
    { path: '/audit', component: Audit },
    { path: '/requests', component: Requests },
    { path: '/c/:c/health', component: Health },
    { path: '/c/:c/schemas', component: Schemas },
    { path: '/c/:c/schemas/:subject', component: Schema },
    { path: '/c/:c/messages', component: MultiMessages },
    { path: '/c/:c/topics', component: Topics },
    { path: '/c/:c/topics/:name/:tab?', component: Topic },
    { path: '/c/:c/groups', component: Groups },
    { path: '/c/:c/groups/:id/:tab?', component: GroupPage },
    { path: '*rest', component: Planned },
  ],
});

render(() => <Router>{(props) => <Shell>{props.children}</Shell>}</Router>, document.getElementById('root')!);
