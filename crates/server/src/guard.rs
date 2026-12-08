//! What every request passes first: a browser sent here by another site is turned away, and no page may frame this one.

use axum::extract::{Request, State};
use axum::http::header::{CONTENT_SECURITY_POLICY, HOST, ORIGIN, X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS};
use axum::http::{HeaderMap, HeaderValue, Method};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::auth::Auth;
use crate::error::ApiError;
use crate::state::Shared;

/// No page frames this one, and it runs no script but its own files (and the WebAssembly they load).
const POLICY: &str = "frame-ancestors 'none'; script-src 'self' 'wasm-unsafe-eval'; object-src 'none'; base-uri 'self'";
const CROSS_SITE: &str = "requests from another site are not taken";

/// The host of `host:port`.
fn host(authority: &str) -> &str {
    match authority.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => authority.rsplit_once(':').map_or(authority, |(h, _)| h),
    }
}

fn loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Whether a path, as under the base path, answers with data and not with a page of the app.
pub(crate) fn data(path: &str) -> bool {
    path.starts_with("/api/") || path == "/mcp" || path == "/metrics"
}

/// Why a request is refused, if it is. `hosts`: the names answered to, when configured. `local_only`: no sign-in, on a loopback address.
fn refused(method: &Method, path: &str, authority: Option<&str>, h: &HeaderMap, hosts: &[String], local_only: bool) -> Option<&'static str> {
    let text = |name: &str| h.get(name).and_then(|v| v.to_str().ok());
    let authority = text(HOST.as_str()).or(authority);
    // A name made to resolve here (DNS rebinding) would otherwise reach everything.
    if !hosts.is_empty() {
        if !authority.is_some_and(|a| hosts.iter().any(|g| crate::rbac::glob(&g.to_ascii_lowercase(), &host(a).to_ascii_lowercase()))) {
            return Some("this server does not answer to that host name; see allowed_hosts");
        }
    } else if local_only && !authority.is_some_and(|a| loopback(host(a))) {
        return Some("without sign-in this server answers to localhost only");
    }
    // Sign-in comes back from the identity provider's site, the SAML answer as a POST.
    if path.ends_with("/api/auth/saml/acs") {
        return None;
    }
    // A read that a page of another site sends a browser to would tell that page, by whether a file or an
    // error comes back, what the user may see. Pages and sign-in may be linked to from anywhere.
    let sign_in = ["/api/auth/oidc/", "/api/auth/saml/"].iter().any(|p| path.starts_with(p));
    if matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS) && !(data(path) && !sign_in && text("sec-fetch-site").is_some()) {
        return None;
    }
    // The browser's own word comes first; a proxy may have rewritten Host.
    let same = match (text("sec-fetch-site"), text(ORIGIN.as_str())) {
        (Some(site), _) => matches!(site, "same-origin" | "none"),
        (None, Some(origin)) => {
            let from = origin.split_once("://").map_or(origin, |(_, a)| a);
            authority.into_iter().chain(text("x-forwarded-host")).any(|a| a.eq_ignore_ascii_case(from))
        }
        // Not a browser.
        (None, None) => true,
    };
    (!same).then_some(CROSS_SITE)
}

pub async fn guard(State(shared): State<Shared>, req: Request, next: Next) -> Response {
    let state = shared.get();
    let local_only = matches!(state.auth, Auth::Disabled) && loopback(host(&state.listen));
    let path = req.uri().path();
    let path = path.strip_prefix(state.base_path.trim_end_matches('/')).filter(|p| p.starts_with('/')).unwrap_or(path);
    let mut res = match refused(req.method(), path, req.uri().authority().map(|a| a.as_str()), req.headers(), &state.allowed_hosts, local_only) {
        Some(why) => ApiError::denied(why).into_response(),
        None => next.run(req).await,
    };
    let h = res.headers_mut();
    h.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.entry(CONTENT_SECURITY_POLICY).or_insert(HeaderValue::from_static(POLICY));
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(method: Method, path: &str, headers: &[(&'static str, &'static str)], local_only: bool) -> bool {
        let h: HeaderMap = headers.iter().map(|(k, v)| (axum::http::HeaderName::from_static(k), HeaderValue::from_static(v))).collect();
        refused(&method, path, None, &h, &[], local_only).is_none()
    }

    #[test]
    fn answers_only_to_the_names_it_was_given() {
        let ask = |name: &'static str, local_only| {
            let h: HeaderMap = [(HOST, HeaderValue::from_static(name))].into_iter().collect();
            refused(&Method::GET, "/", None, &h, &["ottla.corp".to_string(), "*.internal".to_string()], local_only).is_none()
        };
        // A proxy on the same machine hands on the public name; a rebound name is still turned away.
        assert!(ask("ottla.corp", true) && ask("Ottla.Corp:8080", false) && ask("a.internal", false));
        assert!(!ask("evil.example", false) && !ask("127.0.0.1:8080", true));
    }

    #[test]
    fn changes_are_taken_from_this_site_only() {
        let post = |h: &[(&'static str, &'static str)]| ask(Method::POST, "/api/requests/1/approve", h, false);
        assert!(post(&[("host", "ottla.corp")]), "a script sends neither header");
        assert!(post(&[("host", "ottla.corp"), ("origin", "https://ottla.corp")]));
        assert!(post(&[("host", "backend:8080"), ("x-forwarded-host", "ottla.corp"), ("origin", "https://ottla.corp")]));
        assert!(post(&[("host", "backend:8080"), ("origin", "https://ottla.corp"), ("sec-fetch-site", "same-origin")]));
        assert!(!post(&[("host", "ottla.corp"), ("origin", "https://evil.corp")]));
        assert!(!post(&[("host", "ottla.corp"), ("origin", "https://ottla.corp"), ("sec-fetch-site", "same-site")]));
        assert!(!post(&[("host", "ottla.corp"), ("sec-fetch-site", "cross-site")]));
        // Reads of data too, when a browser says where they come from; pages and sign-in are linked to from anywhere.
        let get = |path, site| ask(Method::GET, path, &[("host", "ottla.corp"), ("sec-fetch-site", site)], false);
        assert!(!get("/api/clusters/c/topics/t/messages/export", "cross-site") && !get("/metrics", "same-site"));
        assert!(get("/api/clusters", "same-origin") && get("/api/clusters", "none") && ask(Method::GET, "/api/clusters", &[("host", "ottla.corp")], false));
        assert!(get("/c/prod/topics", "cross-site") && get("/api/auth/oidc/callback", "cross-site") && get("/", "cross-site"));
        assert!(ask(Method::POST, "/ottla/api/auth/saml/acs", &[("host", "ottla.corp"), ("origin", "https://idp.corp"), ("sec-fetch-site", "cross-site")], false));
    }

    #[test]
    fn without_sign_in_a_loopback_server_answers_to_its_own_name_only() {
        let get = |host: &'static str| ask(Method::GET, "/api/clusters", &[("host", host)], true);
        assert!(get("localhost:8080") && get("127.0.0.1:8080") && get("[::1]:8080"));
        assert!(!get("rebound.evil.example:8080") && !ask(Method::GET, "/", &[], true));
        assert!(ask(Method::GET, "/", &[("host", "anything")], false));
    }
}
