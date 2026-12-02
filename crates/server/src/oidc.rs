//! OpenID Connect sign-in: authorization code flow with PKCE.
//!
//! Claims are read from the ID token the provider hands over on the back channel, where TLS to the
//! token endpoint authenticates it (OIDC Core 3.1.3.7), so its signature is not checked again.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Query, State};
use axum::http::header::{LOCATION, SET_COOKIE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde_json::Value;
use sha2::Digest;
use tokio::sync::OnceCell;

use crate::auth::{Auth, now, token};
use crate::error::ApiError;
use crate::state::AppState;

/// How long a sign-in may take between leaving for the provider and coming back.
const PENDING_SECS: u64 = 600;
const MAX_PENDING: usize = 10_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    /// Discovery is read from `<issuer>/.well-known/openid-configuration`.
    pub issuer: String,
    pub client_id: String,
    pub client_secret: String,
    /// `https://<ottla>/api/auth/oidc/callback`, as registered with the provider.
    pub redirect_url: String,
    #[serde(default = "default_scopes")]
    pub scopes: Vec<String>,
    /// First present of this, `email`, `sub`.
    #[serde(default = "default_username_claim")]
    pub username_claim: String,
    /// A list of names; each becomes a `group:<name>` subject for roles.
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
}

fn default_scopes() -> Vec<String> {
    ["openid", "profile", "email"].map(String::from).into()
}

fn default_username_claim() -> String {
    "preferred_username".into()
}

fn default_groups_claim() -> String {
    "groups".into()
}

#[derive(Deserialize)]
struct Discovery {
    authorization_endpoint: String,
    token_endpoint: String,
}

struct Pending {
    verifier: String,
    next: String,
    expires: u64,
}

pub struct Oidc {
    cfg: OidcConfig,
    http: reqwest::Client,
    discovery: OnceCell<Discovery>,
    /// By `state`.
    pending: Mutex<HashMap<String, Pending>>,
}

fn bad_gateway(what: &str, e: impl std::fmt::Display) -> ApiError {
    tracing::warn!("oidc {what}: {e}");
    ApiError::bad_gateway(format!("identity provider: {what} failed"))
}

/// Same-site paths only, so a crafted link cannot bounce the user elsewhere.
fn safe_next(next: Option<String>) -> String {
    next.filter(|n| n.starts_with('/') && !n.starts_with("//") && !n.contains('\\')).unwrap_or_else(|| "/".into())
}

fn challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(verifier.as_bytes()))
}

/// The claims of a JWT, unverified.
fn claims(jwt: &str) -> Option<Value> {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(jwt.split('.').nth(1)?).ok()?).ok()
}

impl Oidc {
    pub fn new(cfg: OidcConfig) -> Self {
        Self { cfg, http: reqwest::Client::new(), discovery: OnceCell::new(), pending: Mutex::default() }
    }

    async fn discovery(&self) -> Result<&Discovery, ApiError> {
        let load = async {
            let url = format!("{}/.well-known/openid-configuration", self.cfg.issuer.trim_end_matches('/'));
            self.http.get(url).send().await?.error_for_status()?.json::<Discovery>().await
        };
        self.discovery.get_or_try_init(|| load).await.map_err(|e| bad_gateway("discovery", e))
    }

    /// Who the claims say signed in, once they are checked to be for this client and current.
    fn identity(&self, c: &Value) -> Result<(String, Vec<String>), String> {
        let text = |k: &str| c.get(k).and_then(Value::as_str).filter(|s| !s.is_empty());
        if text("iss").map(|s| s.trim_end_matches('/')) != Some(self.cfg.issuer.trim_end_matches('/')) {
            return Err("issuer mismatch".into());
        }
        let ours = |v: &Value| v.as_str() == Some(&self.cfg.client_id);
        if !c.get("aud").is_some_and(|a| ours(a) || a.as_array().is_some_and(|l| l.iter().any(ours))) {
            return Err("audience mismatch".into());
        }
        if c.get("exp").and_then(Value::as_u64).is_none_or(|exp| exp <= now()) {
            return Err("token expired".into());
        }
        let user = text(&self.cfg.username_claim).or_else(|| text("email")).or_else(|| text("sub")).ok_or("no username claim")?;
        let groups = c.get(&self.cfg.groups_claim).and_then(Value::as_array).into_iter().flatten().filter_map(|g| g.as_str().map(str::to_string)).collect();
        Ok((user.to_string(), groups))
    }
}

fn redirect(to: &str) -> Response {
    (StatusCode::FOUND, [(LOCATION, to.to_string())]).into_response()
}

fn oidc(s: &AppState) -> Result<(&crate::auth::FormAuth, &Oidc), ApiError> {
    match &s.auth {
        Auth::Form(f) => f.oidc.as_ref().map(|o| (f, o)).ok_or_else(|| ApiError::not_found("oidc")),
        Auth::Disabled => Err(ApiError::not_found("oidc")),
    }
}

#[derive(Deserialize)]
pub struct LoginQuery {
    next: Option<String>,
}

/// Sends the browser to the provider.
pub async fn login(State(s): State<Arc<AppState>>, Query(q): Query<LoginQuery>) -> Result<Response, ApiError> {
    let (_, o) = oidc(&s)?;
    let d = o.discovery().await?;
    let (state, verifier) = (token().map_err(|e| bad_gateway("state", e))?, token().map_err(|e| bad_gateway("state", e))?);
    let mut url = reqwest::Url::parse(&d.authorization_endpoint).map_err(|e| bad_gateway("discovery", e))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &o.cfg.client_id)
        .append_pair("redirect_uri", &o.cfg.redirect_url)
        .append_pair("scope", &o.cfg.scopes.join(" "))
        .append_pair("state", &state)
        .append_pair("code_challenge", &challenge(&verifier))
        .append_pair("code_challenge_method", "S256");
    let mut pending = o.pending.lock().unwrap_or_else(|e| e.into_inner());
    pending.retain(|_, p| p.expires > now());
    if pending.len() >= MAX_PENDING {
        return Err(ApiError::bad_gateway("too many sign-ins in progress"));
    }
    pending.insert(state, Pending { verifier, next: safe_next(q.next), expires: now() + PENDING_SECS });
    Ok(redirect(url.as_str()))
}

#[derive(Deserialize)]
pub struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Tokens {
    id_token: String,
}

/// Where the provider sends the browser back: trades the code for tokens and starts a session.
pub async fn callback(State(s): State<Arc<AppState>>, Query(q): Query<Callback>) -> Result<Response, ApiError> {
    let (f, o) = oidc(&s)?;
    let failed = |user: &str| {
        s.audit.record(user, "", "Session", "oidc_login", "", false);
        redirect("/login?error=sso")
    };
    let pending = q.state.and_then(|st| o.pending.lock().unwrap_or_else(|e| e.into_inner()).remove(&st)).filter(|p| p.expires > now());
    let (Some(p), Some(code), None) = (pending, q.code, q.error) else { return Ok(failed("")) };
    let d = o.discovery().await?;
    let form = [("grant_type", "authorization_code"), ("code", &code), ("redirect_uri", &o.cfg.redirect_url), ("client_id", &o.cfg.client_id), ("client_secret", &o.cfg.client_secret), ("code_verifier", &p.verifier)];
    let reply = o.http.post(&d.token_endpoint).form(&form).send().await.map_err(|e| bad_gateway("token exchange", e))?;
    if !reply.status().is_success() {
        tracing::warn!("oidc token exchange: {}", reply.status());
        return Ok(failed(""));
    }
    let tokens: Tokens = reply.json().await.map_err(|e| bad_gateway("token exchange", e))?;
    let (user, groups) = match claims(&tokens.id_token).ok_or("malformed id token".to_string()).and_then(|c| o.identity(&c)) {
        Ok(who) => who,
        Err(e) => {
            tracing::warn!("oidc id token: {e}");
            return Ok(failed(""));
        }
    };
    s.audit.record(&user, "", "Session", "oidc_login", "", true);
    let cookie = f.sign_in(user, groups, true)?;
    let mut headers = HeaderMap::new();
    headers.insert(LOCATION, p.next.parse().map_err(|_| ApiError::bad_request("next"))?);
    headers.insert(SET_COOKIE, cookie.parse().map_err(|_| ApiError::bad_request("cookie"))?);
    Ok((StatusCode::FOUND, headers).into_response())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn oidc() -> Oidc {
        Oidc::new(OidcConfig { issuer: "https://idp/".into(), client_id: "ottla".into(), client_secret: "s".into(), redirect_url: "x".into(), scopes: default_scopes(), username_claim: default_username_claim(), groups_claim: default_groups_claim() })
    }

    #[test]
    fn identity_needs_our_issuer_audience_and_a_live_token() {
        let o = oidc();
        let ok = json!({ "iss": "https://idp", "aud": ["other", "ottla"], "exp": now() + 60, "email": "amy@x", "sub": "1", "groups": ["dev", 3, "ops"] });
        assert_eq!(o.identity(&ok).unwrap(), ("amy@x".to_string(), vec!["dev".to_string(), "ops".to_string()]));
        let with = |k: &str, v: Value| {
            let mut c = ok.clone();
            c[k] = v;
            o.identity(&c)
        };
        assert_eq!(with("preferred_username", json!("amy")).unwrap().0, "amy");
        assert!(with("iss", json!("https://evil")).is_err());
        assert!(with("aud", json!("other")).is_err());
        assert!(with("exp", json!(now() - 1)).is_err());
    }

    #[test]
    fn next_stays_on_this_site_and_pkce_matches_the_rfc_vector() {
        assert_eq!(safe_next(Some("/c/a?x=1".into())), "/c/a?x=1");
        for bad in ["//evil", "https://evil", "/\\evil"] {
            assert_eq!(safe_next(Some(bad.into())), "/");
        }
        // RFC 7636 appendix B.
        assert_eq!(challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"), "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
        assert_eq!(claims("a.eyJhIjoxfQ.c"), Some(json!({ "a": 1 })));
    }
}
