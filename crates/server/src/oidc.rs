//! OpenID Connect sign-in: authorization code flow with PKCE.
//!
//! `provider` picks where roles' groups come from: a groups claim (generic, Cognito), the hosted
//! domain (Google), or GitHub's API (organizations and teams; plain OAuth, not OIDC).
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
    #[serde(default)]
    pub provider: Provider,
    /// Discovery is read from `<issuer>/.well-known/openid-configuration`.
    /// For GitHub: the site, when it is not github.com.
    #[serde(default)]
    pub issuer: String,
    /// GitHub only: the API root, when it is not the site's own.
    pub api_url: Option<String>,
    pub client_id: String,
    pub client_secret: String,
    /// `https://<ottla>/api/auth/oidc/callback`, as registered with the provider.
    pub redirect_url: String,
    /// Default: `openid profile email`; `read:org` for GitHub.
    pub scopes: Option<Vec<String>>,
    /// First present of this, `email`, `sub`. The default follows the provider.
    pub username_claim: Option<String>,
    /// A name or a list of names; each becomes a `group:<name>` subject for roles.
    /// The default follows the provider.
    pub groups_claim: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    /// Claims `preferred_username` and `groups`.
    #[default]
    Oidc,
    /// Claims `cognito:username` and `cognito:groups`.
    Cognito,
    /// Claim `email`; the Workspace domain (`hd`) is the one group.
    Google,
    /// The login; organizations and `<organization>/<team>` are the groups.
    Github,
}

impl OidcConfig {
    pub fn scopes(&self) -> Vec<String> {
        let default: &[&str] = if self.provider == Provider::Github { &["read:org"] } else { &["openid", "profile", "email"] };
        self.scopes.clone().unwrap_or_else(|| default.iter().map(|s| s.to_string()).collect())
    }

    pub fn username_claim(&self) -> &str {
        self.username_claim.as_deref().unwrap_or(match self.provider {
            Provider::Cognito => "cognito:username",
            Provider::Google => "email",
            _ => "preferred_username",
        })
    }

    pub fn groups_claim(&self) -> &str {
        self.groups_claim.as_deref().unwrap_or(match self.provider {
            Provider::Cognito => "cognito:groups",
            Provider::Google => "hd",
            _ => "groups",
        })
    }

    /// The user and groups the claims name.
    pub fn who(&self, c: &Value) -> Result<(String, Vec<String>), String> {
        let text = |k: &str| c.get(k).and_then(Value::as_str).filter(|s| !s.is_empty());
        // An address the provider says is unverified is not a name to go by.
        let email = || text("email").filter(|_| c.get("email_verified").and_then(Value::as_bool) != Some(false));
        let user = text(self.username_claim()).or_else(email).or_else(|| text("sub")).ok_or("no username claim")?;
        let groups = match c.get(self.groups_claim()) {
            Some(Value::Array(l)) => l.iter().filter_map(|g| g.as_str().map(str::to_string)).collect(),
            Some(Value::String(s)) if !s.is_empty() => vec![s.clone()],
            _ => vec![],
        };
        Ok((user.to_string(), groups))
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.provider == Provider::Github || !self.issuer.is_empty(), "auth.oidc: issuer is required");
        Ok(())
    }

    /// GitHub's site and API roots.
    pub(crate) fn github(&self) -> (String, String) {
        let site = if self.issuer.is_empty() { "https://github.com" } else { self.issuer.trim_end_matches('/') };
        let api = match &self.api_url {
            Some(api) => api.trim_end_matches('/').to_string(),
            None if site == "https://github.com" => "https://api.github.com".into(),
            None => format!("{site}/api/v3"),
        };
        (site.to_string(), api)
    }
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
    /// Hash of the cookie the browser that started this holds.
    browser: Option<String>,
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

/// Same-site paths only, so a crafted link cannot bounce the user elsewhere; and pages of the app only: a
/// link that signed the user in and went on to an export would run it as them, from this site.
pub(crate) fn safe_next(next: Option<String>) -> String {
    // Browsers drop tabs and line breaks from a URL before reading it, take \\ for /, and resolve dot segments.
    let page = |n: &str| {
        let path = n.split(['?', '#']).next().unwrap_or_default();
        !crate::guard::data(path) && !path.split('/').any(|s| s.starts_with('.') || s.to_ascii_lowercase().starts_with("%2e"))
    };
    next.filter(|n| n.starts_with('/') && !n.starts_with("//") && !n.contains('\\') && !n.chars().any(char::is_control) && page(n)).unwrap_or_else(|| "/".into())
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
            if self.cfg.provider == Provider::Github {
                let site = self.cfg.github().0;
                return Ok(Discovery { authorization_endpoint: format!("{site}/login/oauth/authorize"), token_endpoint: format!("{site}/login/oauth/access_token") });
            }
            let url = format!("{}/.well-known/openid-configuration", self.cfg.issuer.trim_end_matches('/'));
            self.http.get(url).send().await?.error_for_status()?.json::<Discovery>().await
        };
        self.discovery.get_or_try_init(|| load).await.map_err(|e: reqwest::Error| bad_gateway("discovery", e))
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
        self.cfg.who(c)
    }

    /// Who an access token belongs to, asked of GitHub's API. Only the first hundred organizations
    /// and teams are read.
    pub(crate) async fn github_identity(&self, access_token: &str) -> Result<(String, Vec<String>), String> {
        let api = self.cfg.github().1;
        let get = async |path: &str| -> Result<Value, String> {
            let req = self.http.get(format!("{api}{path}")).bearer_auth(access_token).header("accept", "application/vnd.github+json").header("user-agent", "ottla");
            let res = req.send().await.and_then(|r| r.error_for_status()).map_err(|e| format!("github {path}: {e}"))?;
            res.json().await.map_err(|e| format!("github {path}: {e}"))
        };
        let user = get("/user").await?;
        let login = user["login"].as_str().filter(|s| !s.is_empty()).ok_or("github: no login")?.to_string();
        let (orgs, teams) = (get("/user/orgs?per_page=100").await?, get("/user/teams?per_page=100").await?);
        let orgs = orgs.as_array().into_iter().flatten().filter_map(|o| o["login"].as_str().map(str::to_string));
        let teams = teams.as_array().into_iter().flatten().filter_map(|t| Some(format!("{}/{}", t["organization"]["login"].as_str()?, t["slug"].as_str()?)));
        Ok((login, orgs.chain(teams).collect()))
    }
}

fn redirect(to: &str) -> Response {
    (StatusCode::FOUND, [(LOCATION, to.to_string())]).into_response()
}

/// A redirect that sets a cookie on the way out.
pub(crate) fn leave(to: &str, cookie: Option<String>) -> Response {
    let mut res = redirect(to);
    if let Some(c) = cookie.and_then(|c| c.parse().ok()) {
        res.headers_mut().insert(SET_COOKIE, c);
    }
    res
}

fn oidc(s: &AppState) -> Result<(&crate::auth::FormAuth, &Oidc), ApiError> {
    match &s.auth {
        Auth::Form(f) => f.oidc.as_ref().map(|o| (f, o)).ok_or_else(|| ApiError::not_found("oidc")),
        _ => Err(ApiError::not_found("oidc")),
    }
}

#[derive(Deserialize)]
pub struct LoginQuery {
    next: Option<String>,
}

/// Sends the browser to the provider.
pub async fn login(State(s): State<Arc<AppState>>, sent: HeaderMap, Query(q): Query<LoginQuery>) -> Result<Response, ApiError> {
    let (f, o) = oidc(&s)?;
    let d = o.discovery().await?;
    let (cookie, browser) = f.sso_start(&sent).map(|(c, b)| (Some(c), Some(b)))?;
    let (state, verifier) = (token().map_err(|e| bad_gateway("state", e))?, token().map_err(|e| bad_gateway("state", e))?);
    let mut url = reqwest::Url::parse(&d.authorization_endpoint).map_err(|e| bad_gateway("discovery", e))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &o.cfg.client_id)
        .append_pair("redirect_uri", &o.cfg.redirect_url)
        .append_pair("scope", &o.cfg.scopes().join(" "))
        .append_pair("state", &state)
        .append_pair("code_challenge", &challenge(&verifier))
        .append_pair("code_challenge_method", "S256");
    let mut pending = o.pending.lock().unwrap_or_else(|e| e.into_inner());
    pending.retain(|_, p| p.expires > now());
    if pending.len() >= MAX_PENDING {
        return Err(ApiError::bad_gateway("too many sign-ins in progress"));
    }
    pending.insert(state, Pending { verifier, next: safe_next(q.next), expires: now() + PENDING_SECS, browser });
    Ok(leave(url.as_str(), cookie))
}

#[derive(Deserialize)]
pub struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Tokens {
    id_token: Option<String>,
    access_token: Option<String>,
}

/// Where the provider sends the browser back: trades the code for tokens and starts a session.
pub async fn callback(State(s): State<Arc<AppState>>, sent: HeaderMap, Query(q): Query<Callback>) -> Result<Response, ApiError> {
    let (f, o) = oidc(&s)?;
    let failed = |user: &str| {
        s.audit.record(user, "", "Session", "oidc_login", "", false);
        redirect(&format!("{}/login?error=sso", s.base_path))
    };
    let pending = q.state.and_then(|st| o.pending.lock().unwrap_or_else(|e| e.into_inner()).remove(&st)).filter(|p| p.expires > now());
    // Someone else's sign-in, handed to this browser as a link, ends here.
    let pending = pending.filter(|p| crate::auth::FormAuth::sso_back(&sent, p.browser.as_deref()));
    let (Some(p), Some(code), None) = (pending, q.code, q.error) else { return Ok(failed("")) };
    let d = o.discovery().await?;
    let form = [
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("redirect_uri", &o.cfg.redirect_url),
        ("client_id", &o.cfg.client_id),
        ("client_secret", &o.cfg.client_secret),
        ("code_verifier", &p.verifier),
    ];
    // GitHub answers form-encoded unless asked for JSON.
    let reply = o.http.post(&d.token_endpoint).header("accept", "application/json").form(&form).send().await.map_err(|e| bad_gateway("token exchange", e))?;
    if !reply.status().is_success() {
        tracing::warn!("oidc token exchange: {}", reply.status());
        return Ok(failed(""));
    }
    let tokens: Tokens = reply.json().await.map_err(|e| bad_gateway("token exchange", e))?;
    let who = match (o.cfg.provider, tokens) {
        (Provider::Github, Tokens { access_token: Some(t), .. }) => o.github_identity(&t).await,
        (Provider::Github, _) => Err("no access token".into()),
        (_, t) => t.id_token.as_deref().and_then(claims).ok_or("malformed id token".to_string()).and_then(|c| o.identity(&c)),
    };
    let (user, groups) = match who {
        Ok(who) => who,
        Err(e) => {
            tracing::warn!("oidc sign-in: {e}");
            return Ok(failed(""));
        }
    };
    if f.reserved(&user) {
        tracing::warn!("oidc sign-in: {user:?} is a user or token name of the configuration");
        return Ok(failed(&user));
    }
    s.audit.record(&user, "", "Session", "oidc_login", "", true);
    let groups = f.more_groups(&user, groups).await;
    let cookie = f.sign_in(user, groups, true)?;
    let mut headers = HeaderMap::new();
    headers.insert(LOCATION, format!("{}{}", s.base_path, p.next).parse().map_err(|_| ApiError::bad_request("next"))?);
    headers.insert(SET_COOKIE, cookie.parse().map_err(|_| ApiError::bad_request("cookie"))?);
    Ok((StatusCode::FOUND, headers).into_response())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn provider(provider: &str, extra: &str) -> Oidc {
        Oidc::new(toml::from_str(&format!("provider = \"{provider}\"\nissuer = \"https://idp/\"\nclient_id = \"ottla\"\nclient_secret = \"s\"\nredirect_url = \"x\"\n{extra}")).unwrap())
    }

    fn oidc() -> Oidc {
        provider("oidc", "")
    }

    #[test]
    fn providers_name_users_and_groups_their_own_way() {
        let c = json!({ "iss": "https://idp", "aud": "ottla", "exp": now() + 60, "sub": "1", "email": "amy@corp.example", "hd": "corp.example", "cognito:username": "amy", "cognito:groups": ["ops"], "roles": ["x"] });
        assert_eq!(provider("cognito", "").identity(&c).unwrap(), ("amy".to_string(), vec!["ops".to_string()]));
        assert_eq!(provider("google", "").identity(&c).unwrap(), ("amy@corp.example".to_string(), vec!["corp.example".to_string()]));
        assert_eq!(provider("oidc", "groups_claim = \"roles\"").identity(&c).unwrap().1, ["x"]);
        assert_eq!(provider("github", "").cfg.scopes(), ["read:org"]);
    }

    #[tokio::test]
    async fn github_groups_are_organizations_and_teams() {
        use axum::routing::get;
        let authed = |h: &HeaderMap| h.get("authorization").is_some_and(|v| v == "Bearer t0k");
        let app = axum::Router::new()
            .route("/user", get(move |h: HeaderMap| async move { if authed(&h) { axum::Json(json!({ "login": "amy" })).into_response() } else { StatusCode::UNAUTHORIZED.into_response() } }))
            .route("/user/orgs", get(|| async { axum::Json(json!([{ "login": "acme" }])) }))
            .route("/user/teams", get(|| async { axum::Json(json!([{ "slug": "kafka", "organization": { "login": "acme" } }])) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });

        let o = provider("github", &format!("api_url = \"{api}\""));
        assert_eq!(o.github_identity("t0k").await.unwrap(), ("amy".to_string(), vec!["acme".to_string(), "acme/kafka".to_string()]));
        assert!(o.github_identity("wrong").await.is_err());
        let Ok(d) = o.discovery().await else { panic!("static discovery") };
        assert_eq!(d.authorization_endpoint, "https://idp/login/oauth/authorize");
        assert_eq!(Oidc::new(OidcConfig { issuer: String::new(), api_url: None, ..o.cfg.clone() }).cfg.github(), ("https://github.com".to_string(), "https://api.github.com".to_string()));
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
        for bad in ["//evil", "https://evil", "/\\evil", "/\t/evil", "/\n/evil", "/api/clusters/c/topics/t/messages/export", "/c/../api/x", "/%2E%2e/api/x", "/metrics?x", "/mcp"] {
            assert_eq!(safe_next(Some(bad.into())), "/");
        }
        // RFC 7636 appendix B.
        assert_eq!(challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"), "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
        assert_eq!(claims("a.eyJhIjoxfQ.c"), Some(json!({ "a": 1 })));
    }
}
