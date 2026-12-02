import { createRouter } from '@solidjs/router';
import { render } from '@solidjs/web';
import './app.css';
import { Clusters } from './pages/clusters';
import { GroupPage, Groups } from './pages/groups';
import { Login } from './pages/login';
import { Brokers, Overview } from './pages/overview';
import { Planned } from './pages/planned';
import { Topic } from './pages/topic';
import { Topics } from './pages/topics';
import { Shell } from './shell';

const Router = createRouter({
  routes: [
    { path: '/login', component: Login },
    { path: '/', component: Clusters },
    { path: '/c/:c', component: Overview },
    { path: '/c/:c/brokers', component: Brokers },
    { path: '/c/:c/topics', component: Topics },
    { path: '/c/:c/topics/:name/:tab?', component: Topic },
    { path: '/c/:c/groups', component: Groups },
    { path: '/c/:c/groups/:id/:tab?', component: GroupPage },
    { path: '*rest', component: Planned },
  ],
});

render(() => <Router>{(props) => <Shell>{props.children}</Shell>}</Router>, document.getElementById('root')!);
