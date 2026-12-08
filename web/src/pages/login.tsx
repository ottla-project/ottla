import { useLocation } from '@solidjs/router';
import { BASE, strip } from '../base';
import { createMemo, createSignal, Loading, Show } from 'solid-js';
import { get, type Me, post } from '../api';

export function Login() {
  const loc = useLocation();
  document.title = 'Sign in | ottla';
  const query = new URLSearchParams(loc.search);
  const [error, setError] = createSignal<string | undefined>(query.get('error') === 'sso' ? 'Single sign-on failed.' : undefined);
  const me = createMemo(() => get<Me>('/auth/me'));
  const [busy, setBusy] = createSignal(false);

  const submit = async (e: SubmitEvent) => {
    e.preventDefault();
    const form = new FormData(e.currentTarget as HTMLFormElement);
    setBusy(true);
    setError(undefined);
    try {
      await post('/auth/login', { username: form.get('username'), password: form.get('password') });
      // Same-site paths only, so a crafted link cannot bounce the user elsewhere. Browsers read \ as /
      // and drop tabs and line breaks, so the URL is resolved before it is believed.
      const next = new URLSearchParams(loc.search).get('next') ?? '/';
      const plain = next.startsWith('/') && !next.startsWith('//') && !/[\\\x00-\x1f\x7f]/.test(next);
      // And a page of the app only: a link that signed the user in and went on to an export would run it as them.
      const to = new URL(BASE + next, location.origin);
      const page = !/^\/(api\/|mcp$|metrics$)/.test(strip(to.pathname));
      location.assign(BASE + (plain && page && to.origin === location.origin ? next : '/'));
    } catch {
      setError('Wrong username or password.');
      setBusy(false);
    }
  };

  return (
    <form class="login" onSubmit={submit}>
      <h1>ottla</h1>
      <label>
        <span class="meta">Username</span>
        <input type="text" name="username" autocomplete="username" required autofocus />
      </label>
      <label>
        <span class="meta">Password</span>
        <input type="password" name="password" autocomplete="current-password" required />
      </label>
      <Show when={error()}>
        <div class="notice danger" role="alert">{error()}</div>
      </Show>
      <button class="primary" type="submit" disabled={busy()}>Sign in</button>
      <Loading>
        <Show when={me().saml}>
          <a class="btn" rel="external" style={{ 'text-align': 'center' }} href={'/api/auth/saml/login?next=' + encodeURIComponent(query.get('next') ?? '/')}>Sign in with SSO</a>
        </Show>
        <Show when={me().oidc}>
          <a class="btn" rel="external" style={{ 'text-align': 'center' }} href={'/api/auth/oidc/login?next=' + encodeURIComponent(query.get('next') ?? '/')}>Sign in with SSO</a>
        </Show>
      </Loading>
    </form>
  );
}
