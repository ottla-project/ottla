//! Sessions, login, and the [`Access`] extractor every handler goes through.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher, PasswordVerifier};
use argon2::{Algorithm, Argon2, Params, Version};
use axum::Json;
use axum::extract::{FromRequestParts, State};
use axum::http::header::{AUTHORIZATION, COOKIE, SET_COOKIE};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::config::AuthConfig;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::AppState;

const COOKIE_NAME: &str = "ottla_session";
/// Held by the browser that left for a single sign-on provider, until it comes back.
const SSO_COOKIE: &str = "ottla_sso";

/// Password checks running at once: each takes Argon2's memory and a blocking thread, and anyone may ask for one.
const LOGINS: usize = 8;
static CHECKING: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> = std::sync::LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(LOGINS)));
/// Of those, how many one address may hold, so that one caller cannot keep everyone else waiting.
const LOGINS_EACH: usize = 4;
static PEERS: std::sync::LazyLock<Mutex<HashMap<std::net::IpAddr, Arc<tokio::sync::Semaphore>>>> = std::sync::LazyLock::new(Mutex::default);

/// The address a request came from, when the listener says.
pub struct Peer(Option<std::net::IpAddr>);

impl<S: Send + Sync> FromRequestParts<S> for Peer {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(parts.extensions.get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|c| c.0.ip())))
    }
}

type Turn = (Option<tokio::sync::OwnedSemaphorePermit>, tokio::sync::OwnedSemaphorePermit);

/// A turn at checking a password, here or at the directory. A short wait for one, so a burst of sign-ins is
/// slow for the others and not refused.
async fn turn(peer: Option<std::net::IpAddr>) -> Result<Turn, ApiError> {
    let each = peer.map(|ip| {
        let mut peers = PEERS.lock().unwrap_or_else(|e| e.into_inner());
        if peers.len() > 10_000 {
            // A permit holds its semaphore, so those in use stay.
            peers.retain(|_, s| Arc::strong_count(s) > 1);
        }
        peers.entry(ip).or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(LOGINS_EACH))).clone()
    });
    let wait = async {
        let own = match each {
            Some(s) => Some(s.acquire_owned().await.ok()?),
            None => None,
        };
        Some((own, CHECKING.clone().acquire_owned().await.ok()?))
    };
    tokio::time::timeout(Duration::from_secs(10), wait).await.ok().flatten().ok_or_else(|| ApiError::busy("too many sign-ins at once; try again in a moment"))
}

/// Longer names and passwords are refused unread.
const MAX_CREDENTIAL: usize = 1024;

fn argon2id() -> Argon2<'static> {
    Argon2::new(Algorithm::Argon2id, Version::V0x13, Params::DEFAULT)
}

/// The only accepted hash: a well-formed argon2id PHC string.
fn parse_hash(hash: &str) -> Option<PasswordHash> {
    PasswordHash::new(hash).ok().filter(|h| h.algorithm.as_str() == "argon2id")
}

pub fn is_argon2id(hash: &str) -> bool {
    parse_hash(hash).is_some()
}

pub fn hash_password(password: &str) -> anyhow::Result<String> {
    Ok(argon2id().hash_password(password.as_bytes()).map_err(|e| anyhow::anyhow!("{e}"))?.to_string())
}

fn verify(password: &str, hash: &str) -> bool {
    parse_hash(hash).is_some_and(|h| argon2id().verify_password(password.as_bytes(), &h).is_ok())
}

// One instance per process; boxing would buy nothing.
#[allow(clippy::large_enum_variant)]
pub enum Auth {
    Disabled,
    Form(FormAuth),
    /// Header names, lower case: the user, and the comma-separated groups.
    Proxy(String, Option<String>),
}

pub struct FormAuth {
    users: HashMap<String, String>,
    /// Verified for unknown users so response time does not reveal which names exist.
    dummy_hash: String,
    ttl: Duration,
    secure_cookie: bool,
    /// By token hash, so neither memory dumps nor the session file hold a usable token. Value: user, expiry in epoch seconds.
    sessions: Mutex<HashMap<String, Session>>,
    pub oidc: Option<crate::oidc::Oidc>,
    pub saml: Option<crate::saml::Saml>,
    /// Takes the issuer's access tokens on /mcp.
    pub mcp_oauth: Option<crate::oauth::Verifier>,
    ldap: Option<crate::ldap::LdapConfig>,
    /// Where sessions survive a restart, when set.
    session_file: Option<PathBuf>,
    /// API tokens: hash to the user it acts as.
    tokens: HashMap<String, String>,
    groups_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Session {
    pub user: String,
    /// Epoch seconds.
    pub expires: u64,
    /// From the identity provider; matched by `group:<name>` subjects.
    #[serde(default)]
    pub groups: Vec<String>,
    /// Signed in through OIDC or LDAP rather than with a password from the config.
    #[serde(default)]
    pub sso: bool,
}

pub(crate) fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// SHA-256 in hex. Session and API tokens are random 256-bit values, so a fast hash is enough.
pub fn token_hash(token: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// A new API token and the hash to put in the config.
pub fn new_api_token() -> anyhow::Result<(String, String)> {
    let t = format!("ottla_{}", token()?);
    let h = token_hash(&t);
    Ok((t, h))
}

impl Auth {
    /// `mcp_oauth` needs `[auth.oidc]`, which the configuration check has seen to.
    pub fn new(cfg: AuthConfig, mcp_oauth: Option<crate::oauth::OauthConfig>) -> anyhow::Result<Self> {
        Ok(match cfg {
            AuthConfig::Disabled => Self::Disabled,
            AuthConfig::Proxy { user_header, groups_header } => Self::Proxy(user_header.to_ascii_lowercase(), groups_header.map(|h| h.to_ascii_lowercase())),
            AuthConfig::Form { users, session_ttl_hours, secure_cookie, session_file, tokens, oidc, saml, ldap, groups_url } => {
                let session_file = session_file.map(PathBuf::from);
                // An unreadable or damaged file only costs the sessions in it.
                let saved = session_file.as_ref().and_then(|p| std::fs::read(p).ok()).and_then(|b| serde_json::from_slice::<HashMap<String, Session>>(&b).ok());
                let mut sessions = saved.unwrap_or_default();
                // A sign-on session under a name the configuration now gives to a user or a token is not that user's.
                let named = |name: &str| users.iter().any(|u| u.name == name);
                let reserved = |name: &str| named(name) || tokens.iter().any(|t| t.name == name);
                sessions.retain(|_, s| s.expires > now() && if s.sso { (oidc.is_some() || saml.is_some() || ldap.is_some()) && !reserved(&s.user) } else { named(&s.user) });
                Self::Form(FormAuth {
                    users: users.into_iter().map(|u| (u.name, u.password_hash)).collect(),
                    dummy_hash: hash_password(&token()?)?,
                    ttl: Duration::from_secs(session_ttl_hours * 3600),
                    secure_cookie,
                    sessions: Mutex::new(sessions),
                    mcp_oauth: mcp_oauth.zip(oidc.clone()).map(|(m, o)| crate::oauth::Verifier::new(m, o)),
                    oidc: oidc.map(crate::oidc::Oidc::new),
                    saml: saml.map(crate::saml::Saml::new).transpose()?,
                    ldap,
                    session_file,
                    tokens: tokens.into_iter().map(|t| (t.hash.to_ascii_lowercase(), t.name)).collect(),
                    groups_url,
                })
            }
        })
    }
}

impl Auth {
    /// Carries the sessions of the configuration this one replaces, where they still apply.
    pub fn adopt(&self, old: &Auth) {
        let (Self::Form(new), Self::Form(old)) = (self, old) else { return };
        let before = old.sessions.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let sso = new.oidc.is_some() || new.saml.is_some() || new.ldap.is_some();
        new.update(|s| s.extend(before.into_iter().filter(|(_, v)| if v.sso { sso && !new.reserved(&v.user) } else { new.users.contains_key(&v.user) })));
    }
}

pub(crate) fn token() -> anyhow::Result<String> {
    let mut buf = [0u8; 32];
    getrandom::fill(&mut buf).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

impl FormAuth {
    fn session(&self, token: &str) -> Option<Session> {
        let key = token_hash(token);
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match sessions.get(&key) {
            Some(s) if s.expires > now() => Some(s.clone()),
            Some(_) => {
                sessions.remove(&key);
                None
            }
            None => None,
        }
    }

    /// Applies `change` to the sessions and saves them when a session file is configured.
    fn update(&self, change: impl FnOnce(&mut HashMap<String, Session>)) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        change(&mut sessions);
        sessions.retain(|_, s| s.expires > now());
        let Some(path) = &self.session_file else { return };
        // Written whole to a sibling, then renamed, so a crash never leaves half a file.
        let tmp = path.with_extension("tmp");
        let saved = serde_json::to_vec(&*sessions).map_err(std::io::Error::other).and_then(|b| write_private(&tmp, &b)).and_then(|()| std::fs::rename(&tmp, path));
        if let Err(e) = saved {
            tracing::warn!("session file {}: {e}", path.display());
        }
    }

    /// A name the configuration gives to a password user or an API token. Roles name subjects by
    /// name alone, so no other identity source may sign anyone in under it.
    pub fn reserved(&self, name: &str) -> bool {
        self.users.contains_key(name) || self.tokens.values().any(|t| t == name)
    }

    /// Ties a sign-in at a provider to this browser: the Set-Cookie to send out with it, and what to
    /// remember of it. The cookie is `SameSite=Lax`, so a provider's cross-site POST comes back without it;
    /// [`crate::saml::acs`] has the browser post once more from here.
    pub fn sso_start(&self, sent: &axum::http::HeaderMap) -> Result<(String, String), ApiError> {
        // One the browser already holds is kept, so a sign-in begun in another tab still ends.
        let held = cookie_value(sent, SSO_COOKIE).filter(|v| (32..=128).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)));
        let value = match held {
            Some(v) => v.to_string(),
            None => token().map_err(|_| ApiError::unauthorized())?,
        };
        let secure = if self.secure_cookie { "; Secure" } else { "" };
        Ok((format!("{SSO_COOKIE}={value}; HttpOnly; SameSite=Lax{secure}; Path=/; Max-Age=600"), token_hash(&value)))
    }

    pub fn sso_sent(headers: &axum::http::HeaderMap) -> bool {
        cookie_value(headers, SSO_COOKIE).is_some()
    }

    /// Whether the browser coming back is the one that left: `want` is what [`Self::sso_start`] remembered.
    pub fn sso_back(headers: &axum::http::HeaderMap, want: Option<&str>) -> bool {
        want.is_none_or(|want| cookie_value(headers, SSO_COOKIE).is_some_and(|v| token_hash(v) == want))
    }

    /// Starts a session; the result is the Set-Cookie value.
    pub fn sign_in(&self, user: String, groups: Vec<String>, sso: bool) -> Result<String, ApiError> {
        if sso && self.reserved(&user) {
            tracing::warn!("sign-in refused: {user:?} is a user or token name of the configuration");
            return Err(ApiError::unauthorized());
        }
        let token = token().map_err(|_| ApiError::unauthorized())?;
        self.update(|s| drop(s.insert(token_hash(&token), Session { user, expires: now() + self.ttl.as_secs(), groups, sso })));
        Ok(self.cookie(&token, self.ttl.as_secs()))
    }

    /// The groups the identity source gave, and those the configured service adds. A service that does not answer adds none.
    pub async fn more_groups(&self, user: &str, mut groups: Vec<String>) -> Vec<String> {
        let Some(url) = &self.groups_url else { return groups };
        let asked = async {
            let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build()?;
            http.get(url).query(&[("user", user)]).send().await?.error_for_status()?.json::<serde_json::Value>().await
        };
        match asked.await {
            Ok(v) => {
                let list = v.get("groups").unwrap_or(&v).as_array().cloned().unwrap_or_default();
                groups.extend(list.iter().filter_map(|g| g.as_str().map(str::to_string)).filter(|g| !groups.contains(g)).collect::<Vec<_>>());
            }
            Err(e) => tracing::warn!("auth.groups_url: {e}"),
        }
        groups
    }

    /// On /mcp, or everywhere when so configured, who an access token of the OIDC issuer belongs to.
    async fn oauth_user(&self, parts: &Parts) -> Option<(String, Vec<String>)> {
        let verifier = self.mcp_oauth.as_ref().filter(|v| v.api() || parts.uri.path() == "/mcp")?;
        let token = parts.headers.get(AUTHORIZATION)?.to_str().ok()?.strip_prefix("Bearer ")?.trim();
        verifier.verify(token).await.inspect_err(|e| tracing::debug!("mcp oauth: token refused: {e}")).ok().filter(|(user, _)| !self.reserved(user))
    }

    fn bearer_user(&self, parts: &Parts) -> Option<String> {
        let header = parts.headers.get(AUTHORIZATION)?.to_str().ok()?;
        self.tokens.get(&token_hash(header.strip_prefix("Bearer ")?.trim())).cloned()
    }

    fn cookie(&self, value: &str, max_age: u64) -> String {
        let secure = if self.secure_cookie { "; Secure" } else { "" };
        // Strict with single sign-on too: the provider's redirect back lands on a page of the app, which needs no
        // cookie, and what the page then asks for is from this site. So no other site's link is followed as the user.
        format!("{COOKIE_NAME}={value}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age}{secure}")
    }
}

/// Owner-only: the file holds who is signed in.
pub(crate) fn write_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path)?;
    // The mode above is for a new file; one that was there keeps its own.
    #[cfg(unix)]
    file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    file.write_all(bytes)
}

fn cookie_value<'a>(headers: &'a axum::http::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get_all(COOKIE).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(';')).find_map(|kv| kv.trim().strip_prefix(name)?.strip_prefix('='))
}

fn session_token(parts: &Parts) -> Option<&str> {
    cookie_value(&parts.headers, COOKIE_NAME)
}

/// Who the proxy says is calling.
fn proxied(parts: &Parts, user: &str, groups: Option<&str>) -> Option<(String, Vec<String>)> {
    let header = |name: &str| parts.headers.get(name)?.to_str().ok().map(str::trim).filter(|v| !v.is_empty());
    let groups = groups.and_then(header).map(|g| g.split(',').map(|g| g.trim().to_string()).filter(|g| !g.is_empty()).collect());
    Some((header(user)?.to_string(), groups.unwrap_or_default()))
}

/// The caller's identity and what it may do. Extracting it enforces authentication.
#[derive(Clone)]
pub struct Access {
    pub user: String,
    groups: Vec<String>,
    state: Arc<AppState>,
}

impl FromRequestParts<crate::state::Shared> for Access {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, shared: &crate::state::Shared) -> Result<Self, ApiError> {
        let state = &shared.get();
        let (user, groups) = match &state.auth {
            Auth::Disabled => ("anonymous".to_string(), vec![]),
            Auth::Proxy(user, groups) => proxied(parts, user, groups.as_deref()).ok_or_else(ApiError::unauthorized)?,
            Auth::Form(f) => match f.bearer_user(parts) {
                Some(user) => (user, vec![]),
                None => match session_token(parts).and_then(|t| f.session(t)) {
                    Some(s) => (s.user, s.groups),
                    None => f.oauth_user(parts).await.ok_or_else(ApiError::unauthorized)?,
                },
            },
        };
        Ok(Self { user, groups, state: state.clone() })
    }
}

impl Access {
    /// `user:<name>`, then a `group:<name>` per group.
    fn subjects(&self) -> impl Iterator<Item = String> {
        std::iter::once(format!("user:{}", self.user)).chain(self.groups.iter().map(|g| format!("group:{g}")))
    }

    fn unrestricted(&self) -> bool {
        matches!(self.state.auth, Auth::Disabled)
    }

    pub fn sees_cluster(&self, cluster: &str) -> bool {
        self.unrestricted() || self.subjects().any(|s| self.state.rbac.sees_cluster(&s, cluster))
    }

    /// Hidden clusters look the same as missing ones.
    pub fn cluster(&self, cluster: &str) -> Result<(), ApiError> {
        self.sees_cluster(cluster).then_some(()).ok_or_else(|| ApiError::not_found(format!("cluster {cluster}")))
    }

    /// May read and replace the whole configuration: whoever may edit the application config of
    /// every cluster.
    /// Without clusters there is nothing to hold that on, so nobody does.
    pub fn config_admin(&self) -> bool {
        self.unrestricted() || (self.state.configs().next().is_some() && self.state.configs().all(|c| self.allowed(&c.name, Resource::ApplicationConfig, Action::Edit, "")))
    }

    /// May do this to every name of the resource; for what cannot be filtered name by name.
    pub fn all(&self, cluster: &str, resource: Resource, action: Action) -> bool {
        self.unrestricted() || self.subjects().any(|s| self.state.rbac.covers_all(&s, cluster, resource, action))
    }

    /// May change something of the resource's kind in the cluster.
    pub fn changes(&self, cluster: &str, resource: Resource) -> bool {
        self.unrestricted() || self.subjects().any(|s| self.state.rbac.changes(&s, cluster, resource))
    }

    pub fn audit(&self, resource: &str, action: &str, allowed: bool) {
        self.state.audit.record(&self.user, "", resource, action, "", allowed);
    }

    /// A read-only cluster takes no change, whoever asks. This server's own configuration is not the cluster's.
    fn frozen(&self, cluster: &str, resource: Resource, action: Action) -> bool {
        !matches!(action, Action::View | Action::MessagesRead) && resource != Resource::ApplicationConfig && self.state.read_only(cluster)
    }

    /// For filtering lists; not audited.
    pub fn allowed(&self, cluster: &str, resource: Resource, action: Action, name: &str) -> bool {
        if self.frozen(cluster, resource, action) {
            return false;
        }
        self.unrestricted() || self.subjects().any(|s| self.state.rbac.allowed(&s, cluster, resource, action, name))
    }

    /// For acting on one named resource; writes an audit record either way.
    pub fn check(&self, cluster: &str, resource: Resource, action: Action, name: &str) -> Result<(), ApiError> {
        self.cluster(cluster)?;
        let allowed = self.allowed(cluster, resource, action, name);
        self.state.audit.record(&self.user, cluster, &format!("{resource:?}"), action.as_str(), name, allowed);
        match allowed {
            true => Ok(()),
            false if self.frozen(cluster, resource, action) => Err(ApiError::read_only(cluster)),
            false => Err(ApiError::forbidden()),
        }
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Login {
    username: String,
    password: String,
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Me {
    auth_enabled: bool,
    user: Option<String>,
    /// Single sign-on is offered.
    oidc: bool,
    saml: bool,
    /// A proxy signs users in and out; there is no session here to end.
    proxy: bool,
}

pub async fn login(State(s): State<Arc<AppState>>, peer: Peer, Json(req): Json<Login>) -> Result<Response, ApiError> {
    let Auth::Form(f) = &s.auth else { return Err(ApiError::not_found("login")) };
    if req.username.len() > MAX_CREDENTIAL || req.password.len() > MAX_CREDENTIAL {
        return Err(ApiError::unauthorized());
    }
    let checking = turn(peer.0).await?;
    let hash = f.users.get(&req.username).unwrap_or(&f.dummy_hash).clone();
    let known = f.users.contains_key(&req.username);
    let password = req.password.clone();
    // Argon2 is deliberately slow; keep it off the async workers. The permit goes with the work, which outlives a caller that hangs up.
    let check = move || {
        let _checking = checking;
        verify(&password, &hash)
    };
    let local = tokio::task::spawn_blocking(check).await.unwrap_or(false) && known;
    // The directory is asked only about users the config does not define.
    let found = match &f.ldap {
        Some(ldap) if !known => {
            let _turn = turn(peer.0).await?;
            ldap.authenticate(&req.username, &req.password).await.map_err(|e| {
                tracing::warn!("ldap: {e}");
                ApiError::bad_gateway("directory: sign-in failed")
            })?
        }
        _ => None,
    };
    let ok = local || found.is_some();
    s.audit.record(&req.username, "", "Session", "login", "", ok);
    if !ok {
        return Err(ApiError::unauthorized());
    }
    // The directory's own spelling of the name, not what was typed: one account is one user.
    let (user, groups) = found.unwrap_or((req.username, vec![]));
    let groups = f.more_groups(&user, groups).await;
    let cookie = f.sign_in(user.clone(), groups, !local)?;
    let me = Me { auth_enabled: true, user: Some(user), oidc: f.oidc.is_some(), saml: f.saml.is_some(), proxy: false };
    Ok(([(SET_COOKIE, cookie)], Json(me)).into_response())
}

pub async fn logout(State(s): State<Arc<AppState>>, parts: Parts) -> Response {
    let Auth::Form(f) = &s.auth else { return ().into_response() };
    if let Some(t) = session_token(&parts) {
        f.update(|s| drop(s.remove(&token_hash(t))));
    }
    [(SET_COOKIE, f.cookie("", 0))].into_response()
}

/// Never 401s, so the frontend can ask who is signed in before deciding to show the login page.
pub async fn me(State(s): State<Arc<AppState>>, parts: Parts) -> Json<Me> {
    Json(match &s.auth {
        Auth::Disabled => Me { auth_enabled: false, user: None, oidc: false, saml: false, proxy: false },
        Auth::Proxy(user, _) => Me { auth_enabled: true, user: proxied(&parts, user, None).map(|(u, _)| u), oidc: false, saml: false, proxy: true },
        Auth::Form(f) => Me { auth_enabled: true, user: session_token(&parts).and_then(|t| f.session(t)).map(|s| s.user), oidc: f.oidc.is_some(), saml: f.saml.is_some(), proxy: false },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn other(alg: Algorithm) -> String {
        Argon2::new(alg, Version::V0x13, Params::DEFAULT).hash_password(b"pw").unwrap().to_string()
    }

    #[tokio::test]
    async fn one_address_cannot_take_every_turn() {
        let ip = |n: u8| Some(std::net::IpAddr::from([10, 0, 0, n]));
        let mut held = vec![];
        for _ in 0..LOGINS_EACH {
            held.push(turn(ip(1)).await.unwrap());
        }
        let fifth = tokio::time::timeout(Duration::from_millis(50), turn(ip(1))).await;
        assert!(fifth.is_err() && turn(ip(2)).await.is_ok());
    }

    #[test]
    fn sessions_survive_a_restart_through_the_session_file() {
        let path = std::env::temp_dir().join(format!("ottla-sessions-{}.json", token().unwrap()));
        let cfg = || AuthConfig::Form {
            users: vec![crate::config::UserConfig { name: "amy".into(), password_hash: hash_password("pw").unwrap() }],
            session_ttl_hours: 1,
            secure_cookie: false,
            session_file: Some(path.to_string_lossy().into_owned()),
            tokens: vec![],
            oidc: None,
            saml: None,
            ldap: None,
            groups_url: None,
        };
        let Auth::Form(first) = Auth::new(cfg(), None).unwrap() else { panic!() };
        first.update(|s| {
            let session = |user: &str, expires| Session { user: user.into(), expires, groups: vec![], sso: false };
            s.insert(token_hash("live"), session("amy", now() + 60));
            s.insert(token_hash("stale"), session("amy", now() - 1));
            s.insert(token_hash("gone"), session("bob", now() + 60));
            s.insert(token_hash("sso"), Session { sso: true, ..session("eve", now() + 60) });
        });
        assert!(!std::fs::read_to_string(&path).unwrap().contains("live"), "the file holds hashes, not tokens");

        let Auth::Form(second) = Auth::new(cfg(), None).unwrap() else { panic!() };
        let user = |t| second.session(t).map(|s| s.user);
        assert_eq!(user("live").as_deref(), Some("amy"));
        assert_eq!(user("stale"), None);
        assert_eq!(user("gone"), None, "a user removed from the config loses the session");
        assert_eq!(user("sso"), None, "single sign-on sessions end when OIDC is turned off");

        // With sign-on kept, a sign-on session stays unless its name has since been given to a user or a token.
        let ldap: crate::ldap::LdapConfig = toml::from_str("url = \"ldap://127.0.0.1:1\"\nbind_dn = \"cn=a\"\nbind_password = \"p\"\nuser_base = \"ou=p\"").unwrap();
        let with = |tokens| match cfg() {
            AuthConfig::Form { users, session_ttl_hours, secure_cookie, session_file, oidc, saml, groups_url, .. } => {
                AuthConfig::Form { users, session_ttl_hours, secure_cookie, session_file, tokens, oidc, saml, ldap: Some(ldap.clone()), groups_url }
            }
            other => other,
        };
        let Auth::Form(third) = Auth::new(with(vec![]), None).unwrap() else { panic!() };
        third.update(|s| {
            for name in ["eve", "amy", "ci"] {
                s.insert(token_hash(name), Session { user: name.into(), expires: now() + 60, groups: vec![], sso: true });
            }
        });
        let token = || crate::config::TokenConfig { name: "ci".into(), hash: "00".into() };
        for fourth in [Auth::new(with(vec![token()]), None).unwrap(), {
            let fresh = Auth::new(with(vec![token()]), None).unwrap();
            fresh.adopt(&Auth::Form(third));
            fresh
        }] {
            let Auth::Form(fourth) = fourth else { panic!() };
            let user = |t| fourth.session(t).map(|s| s.user);
            assert_eq!((user("eve").as_deref(), user("amy"), user("ci")), (Some("eve"), None, None));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn hashes_and_verifies_argon2id() {
        let h = hash_password("pw").unwrap();
        assert!(h.starts_with("$argon2id$v=19$"));
        assert!(is_argon2id(&h));
        assert!(verify("pw", &h));
        assert!(!verify("nope", &h));
    }

    #[test]
    fn rejects_other_algorithms_even_with_the_right_password() {
        for alg in [Algorithm::Argon2i, Algorithm::Argon2d] {
            let h = other(alg);
            assert!(!is_argon2id(&h));
            assert!(!verify("pw", &h));
        }
        assert!(!is_argon2id("plaintext"));
    }
}
