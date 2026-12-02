//! Sessions, login, and the [`Access`] extractor every handler goes through.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use argon2::{Algorithm, Argon2, Params, Version};
use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher, PasswordVerifier};
use axum::Json;
use axum::extract::{FromRequestParts, State};
use axum::http::header::{COOKIE, SET_COOKIE};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::config::AuthConfig;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::AppState;

const COOKIE_NAME: &str = "ottla_session";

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

pub enum Auth {
    Disabled,
    Form(FormAuth),
}

pub struct FormAuth {
    users: HashMap<String, String>,
    /// Verified for unknown users so response time does not reveal which names exist.
    dummy_hash: String,
    ttl: Duration,
    secure_cookie: bool,
    sessions: Mutex<HashMap<String, (String, Instant)>>,
}

impl Auth {
    pub fn new(cfg: AuthConfig) -> anyhow::Result<Self> {
        Ok(match cfg {
            AuthConfig::Disabled => Self::Disabled,
            AuthConfig::Form { users, session_ttl_hours, secure_cookie } => Self::Form(FormAuth {
                users: users.into_iter().map(|u| (u.name, u.password_hash)).collect(),
                dummy_hash: hash_password(&token()?)?,
                ttl: Duration::from_secs(session_ttl_hours * 3600),
                secure_cookie,
                sessions: Mutex::default(),
            }),
        })
    }
}

fn token() -> anyhow::Result<String> {
    let mut buf = [0u8; 32];
    getrandom::fill(&mut buf).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

impl FormAuth {
    fn session_user(&self, token: &str) -> Option<String> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match sessions.get(token) {
            Some((user, expires)) if *expires > Instant::now() => Some(user.clone()),
            Some(_) => {
                sessions.remove(token);
                None
            }
            None => None,
        }
    }

    fn cookie(&self, value: &str, max_age: u64) -> String {
        let secure = if self.secure_cookie { "; Secure" } else { "" };
        format!("{COOKIE_NAME}={value}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age}{secure}")
    }
}

fn session_token(parts: &Parts) -> Option<&str> {
    parts
        .headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .find_map(|kv| kv.trim().strip_prefix(COOKIE_NAME)?.strip_prefix('='))
}

/// The caller's identity and what it may do. Extracting it enforces authentication.
pub struct Access {
    pub user: String,
    state: Arc<AppState>,
}

impl FromRequestParts<Arc<AppState>> for Access {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &Arc<AppState>) -> Result<Self, ApiError> {
        let user = match &state.auth {
            Auth::Disabled => "anonymous".to_string(),
            Auth::Form(f) => session_token(parts).and_then(|t| f.session_user(t)).ok_or_else(ApiError::unauthorized)?,
        };
        Ok(Self { user, state: state.clone() })
    }
}

impl Access {
    fn subject(&self) -> String {
        format!("user:{}", self.user)
    }

    fn unrestricted(&self) -> bool {
        matches!(self.state.auth, Auth::Disabled)
    }

    pub fn sees_cluster(&self, cluster: &str) -> bool {
        self.unrestricted() || self.state.rbac.sees_cluster(&self.subject(), cluster)
    }

    /// Hidden clusters look the same as missing ones.
    pub fn cluster(&self, cluster: &str) -> Result<(), ApiError> {
        self.sees_cluster(cluster).then_some(()).ok_or_else(|| ApiError::not_found(format!("cluster {cluster}")))
    }

    /// For filtering lists; not audited.
    pub fn allowed(&self, cluster: &str, resource: Resource, action: Action, name: &str) -> bool {
        self.unrestricted() || self.state.rbac.allowed(&self.subject(), cluster, resource, action, name)
    }

    /// For acting on one named resource; writes an audit record either way.
    pub fn check(&self, cluster: &str, resource: Resource, action: Action, name: &str) -> Result<(), ApiError> {
        self.cluster(cluster)?;
        let allowed = self.allowed(cluster, resource, action, name);
        audit(&self.user, cluster, &format!("{resource:?}"), action.as_str(), name, allowed);
        allowed.then_some(()).ok_or_else(ApiError::forbidden)
    }
}

fn audit(user: &str, cluster: &str, resource: &str, action: &str, name: &str, allowed: bool) {
    tracing::info!(target: "audit", user, cluster, resource, action, name, allowed);
}

#[derive(Deserialize)]
pub struct Login {
    username: String,
    password: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Me {
    auth_enabled: bool,
    user: Option<String>,
}

pub async fn login(State(s): State<Arc<AppState>>, Json(req): Json<Login>) -> Result<Response, ApiError> {
    let Auth::Form(f) = &s.auth else { return Err(ApiError::not_found("login")) };
    let hash = f.users.get(&req.username).unwrap_or(&f.dummy_hash).clone();
    let known = f.users.contains_key(&req.username);
    let password = req.password;
    // Argon2 is deliberately slow; keep it off the async workers.
    let ok = tokio::task::spawn_blocking(move || verify(&password, &hash)).await.unwrap_or(false) && known;
    audit(&req.username, "", "Session", "login", "", ok);
    if !ok {
        return Err(ApiError::unauthorized());
    }
    let token = token().map_err(|_| ApiError::unauthorized())?;
    f.sessions.lock().unwrap_or_else(|e| e.into_inner()).insert(token.clone(), (req.username.clone(), Instant::now() + f.ttl));
    let me = Me { auth_enabled: true, user: Some(req.username) };
    Ok(([(SET_COOKIE, f.cookie(&token, f.ttl.as_secs()))], Json(me)).into_response())
}

pub async fn logout(State(s): State<Arc<AppState>>, parts: Parts) -> Response {
    let Auth::Form(f) = &s.auth else { return ().into_response() };
    if let Some(t) = session_token(&parts) {
        f.sessions.lock().unwrap_or_else(|e| e.into_inner()).remove(t);
    }
    [(SET_COOKIE, f.cookie("", 0))].into_response()
}

/// Never 401s, so the frontend can ask who is signed in before deciding to show the login page.
pub async fn me(State(s): State<Arc<AppState>>, parts: Parts) -> Json<Me> {
    Json(match &s.auth {
        Auth::Disabled => Me { auth_enabled: false, user: None },
        Auth::Form(f) => Me { auth_enabled: true, user: session_token(&parts).and_then(|t| f.session_user(t)) },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn other(alg: Algorithm) -> String {
        Argon2::new(alg, Version::V0x13, Params::DEFAULT).hash_password(b"pw").unwrap().to_string()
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
