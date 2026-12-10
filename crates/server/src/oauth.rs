//! OAuth for MCP clients: this server as an OAuth 2.1 resource server, as the MCP authorization
//! spec asks (RFC 9728 metadata, RFC 8707 audience).
//!
//! An MCP client may present an access token of the [auth.oidc] issuer in place of an API token.
//! It is taken when it is a JWT signed by one of the issuer's published keys, issued for this
//! resource, and current. An opaque token is taken when the issuer says so: by RFC 7662
//! introspection when `introspect = true`, and for GitHub by its token check for this OAuth app.
//! Such a token opens /mcp and nothing else, unless `api = true`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::Auth;
use crate::error::ApiError;
use crate::oidc::{OidcConfig, Provider};
use crate::state::AppState;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OauthConfig {
    /// This server's /mcp URL as clients reach it, e.g. https://ottla.example.com/mcp.
    pub resource: String,
    /// The audiences a token may be issued for; the resource alone when absent.
    pub audiences: Option<Vec<String>>,
    /// Take these tokens on the REST API too, not only on /mcp.
    #[serde(default)]
    pub api: bool,
    /// Ask the issuer about tokens that are not JWTs (RFC 7662), as the [auth.oidc] client.
    #[serde(default)]
    pub introspect: bool,
    /// The introspection endpoint, when discovery does not name one.
    pub introspection_url: Option<String>,
}

impl OauthConfig {
    fn url(&self) -> anyhow::Result<reqwest::Url> {
        let url = reqwest::Url::parse(&self.resource).map_err(|e| anyhow::anyhow!("mcp.oauth: resource: {e}"))?;
        anyhow::ensure!(matches!(url.scheme(), "http" | "https") && url.fragment().is_none(), "mcp.oauth: resource must be an http(s) URL without a fragment");
        Ok(url)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        self.url().map(drop)
    }

    /// Where RFC 9728 puts the metadata of this resource: the well-known path, then the resource's own.
    fn metadata_url(&self) -> String {
        let Ok(mut url) = self.url() else { return String::new() };
        let path = url.path().trim_end_matches('/').to_string();
        url.set_path(&format!("/.well-known/oauth-protected-resource{path}"));
        url.set_query(None);
        url.into()
    }
}

/// How soon the keys may be read again when a token names one that is not among them.
const REFETCH: Duration = Duration::from_secs(60);

/// Signatures only the issuer can make; a shared-secret algorithm would let anyone who knows a public key sign.
const ASYMMETRIC: [Algorithm; 9] = [Algorithm::RS256, Algorithm::RS384, Algorithm::RS512, Algorithm::PS256, Algorithm::PS384, Algorithm::PS512, Algorithm::ES256, Algorithm::ES384, Algorithm::EdDSA];

#[derive(Default)]
struct Keys {
    keys: Vec<Jwk>,
    fetched: Option<Instant>,
}

impl Keys {
    /// The key the token names, or every key when it names none.
    fn named(&self, kid: Option<&str>) -> Vec<Jwk> {
        self.keys.iter().filter(|k| kid.is_none() || k.common.key_id.as_deref() == kid).cloned().collect()
    }
}

/// How long the issuer's verdict on an opaque token is reused; a taken token no longer than it lives.
const VERDICT: Duration = Duration::from_secs(60);
const MAX_VERDICTS: usize = 10_000;

type Who = (String, Vec<String>);
/// A verdict on a token, until when it holds.
type Verdict = (Result<Who, String>, Instant);

pub struct Verifier {
    cfg: OauthConfig,
    oidc: OidcConfig,
    http: reqwest::Client,
    keys: tokio::sync::Mutex<Keys>,
    /// GitHub's API, for its tokens.
    github: Option<crate::oidc::Oidc>,
    introspection: tokio::sync::OnceCell<String>,
    /// By the token's SHA-256: who it is, or why not, until when.
    verdicts: std::sync::Mutex<std::collections::HashMap<[u8; 32], Verdict>>,
}

fn trimmed(s: &str) -> &str {
    s.trim_end_matches('/')
}

impl Verifier {
    pub fn new(cfg: OauthConfig, oidc: OidcConfig) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap_or_default();
        let github = (oidc.provider == Provider::Github).then(|| crate::oidc::Oidc::new(oidc.clone()));
        Self { cfg, oidc, http, keys: Default::default(), github, introspection: Default::default(), verdicts: Default::default() }
    }

    pub fn api(&self) -> bool {
        self.cfg.api
    }

    /// The WWW-Authenticate value that tells a client where to learn how to get a token.
    pub fn challenge(&self) -> String {
        format!("Bearer resource_metadata=\"{}\"", self.cfg.metadata_url())
    }

    fn metadata(&self) -> Value {
        let issuer = if self.oidc.provider == Provider::Github { self.oidc.github().0 } else { self.oidc.issuer.clone() };
        json!({ "resource": self.cfg.resource, "authorization_servers": [issuer], "bearer_methods_supported": ["header"], "scopes_supported": self.oidc.scopes() })
    }

    async fn fetch(&self) -> Result<Vec<Jwk>, reqwest::Error> {
        let get = async |url: &str| self.http.get(url).send().await?.error_for_status()?.json::<Value>().await;
        let discovery = get(&format!("{}/.well-known/openid-configuration", trimmed(&self.oidc.issuer))).await?;
        let set = get(discovery["jwks_uri"].as_str().unwrap_or_default()).await?;
        // One by one: a key of a kind this build does not know must not cost the others.
        Ok(set["keys"].as_array().into_iter().flatten().filter_map(|k| serde_json::from_value(k.clone()).ok()).collect())
    }

    /// Reads the keys again when the one asked for is missing: issuers rotate them.
    async fn keys(&self, kid: Option<&str>) -> Vec<Jwk> {
        let mut keys = self.keys.lock().await;
        if keys.named(kid).is_empty() && keys.fetched.is_none_or(|at| at.elapsed() > REFETCH) {
            keys.fetched = Some(Instant::now());
            match self.fetch().await {
                Ok(fresh) => keys.keys = fresh,
                Err(e) => tracing::warn!("mcp oauth: reading the issuer's keys: {e}"),
            }
        }
        keys.named(kid)
    }

    /// Who the verified claims are about, once they are checked to be from the issuer and for this resource.
    fn accept(&self, c: &Value) -> Result<(String, Vec<String>), String> {
        if c.get("iss").and_then(Value::as_str).map(trimmed) != Some(trimmed(&self.oidc.issuer)) {
            return Err("issuer mismatch".into());
        }
        let wanted = self.cfg.audiences.as_deref().unwrap_or(std::slice::from_ref(&self.cfg.resource));
        let ours = |v: &Value| v.as_str().is_some_and(|a| wanted.iter().any(|w| trimmed(w) == trimmed(a)));
        // Some issuers name the client in client_id and leave aud out of access tokens.
        let aud = c.get("aud").or_else(|| c.get("client_id"));
        if !aud.is_some_and(|a| ours(a) || a.as_array().is_some_and(|l| l.iter().any(ours))) {
            return Err("audience mismatch".into());
        }
        self.oidc.who(c)
    }

    /// The user and groups of a bearer token, or why it is not taken.
    pub async fn verify(&self, token: &str) -> Result<Who, String> {
        let header = match jsonwebtoken::decode_header(token) {
            Ok(h) => h,
            Err(_) if self.github.is_some() || self.cfg.introspect => return self.opaque(token).await,
            Err(e) => return Err(e.to_string()),
        };
        if !ASYMMETRIC.contains(&header.alg) {
            return Err(format!("algorithm {:?} is not accepted", header.alg));
        }
        let mut validation = Validation::new(header.alg);
        validation.validate_aud = false;
        validation.validate_nbf = true;
        let mut why = "no key of the issuer matches".to_string();
        for jwk in self.keys(header.kid.as_deref()).await {
            let Ok(key) = DecodingKey::from_jwk(&jwk) else { continue };
            match jsonwebtoken::decode::<Value>(token, &key, &validation) {
                Ok(data) => return self.accept(&data.claims),
                Err(e) => why = e.to_string(),
            }
        }
        Err(why)
    }
}

impl Verifier {
    /// The issuer's verdict on a token that is not a JWT, reused for a while.
    async fn opaque(&self, token: &str) -> Result<Who, String> {
        use sha2::Digest;
        let key: [u8; 32] = sha2::Sha256::digest(token.as_bytes()).into();
        if let Some((v, _)) = self.verdicts.lock().unwrap_or_else(|e| e.into_inner()).get(&key).filter(|(_, until)| *until > Instant::now()) {
            return v.clone();
        }
        let (verdict, life) = match &self.github {
            Some(g) => (self.github_check(g, token).await, VERDICT),
            None => self.introspect(token).await,
        };
        let mut all = self.verdicts.lock().unwrap_or_else(|e| e.into_inner());
        if all.len() >= MAX_VERDICTS {
            all.retain(|_, (_, until)| *until > Instant::now());
        }
        if all.len() < MAX_VERDICTS {
            all.insert(key, (verdict.clone(), Instant::now() + life.min(VERDICT)));
        }
        verdict
    }

    /// GitHub says whether the token was issued to this OAuth app; a token of another app is not ours to take.
    async fn github_check(&self, g: &crate::oidc::Oidc, token: &str) -> Result<Who, String> {
        let api = self.oidc.github().1;
        let url = format!("{api}/applications/{}/token", self.oidc.client_id);
        let req = self.http.post(url).basic_auth(&self.oidc.client_id, Some(&self.oidc.client_secret)).header("accept", "application/vnd.github+json").header("user-agent", "ottla");
        let res = req.json(&json!({ "access_token": token })).send().await.map_err(|e| format!("github token check: {e}"))?;
        if res.status() == reqwest::StatusCode::NOT_FOUND || res.status() == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
            return Err("not a token of this app".into());
        }
        let body: Value = res.error_for_status().map_err(|e| format!("github token check: {e}"))?.json().await.map_err(|e| e.to_string())?;
        if body["app"]["client_id"].as_str() != Some(self.oidc.client_id.as_str()) {
            return Err("not a token of this app".into());
        }
        g.github_identity(token).await
    }

    /// RFC 7662, as the [auth.oidc] client. The verdict lives until the token expires, a minute at most.
    async fn introspect(&self, token: &str) -> (Result<Who, String>, Duration) {
        let refused = |e: String| (Err(e), VERDICT);
        let url = self.introspection.get_or_try_init(|| async {
            if let Some(u) = &self.cfg.introspection_url {
                return Ok(u.clone());
            }
            let discovery: Value = self.http.get(format!("{}/.well-known/openid-configuration", trimmed(&self.oidc.issuer))).send().await?.error_for_status()?.json().await?;
            Ok::<_, reqwest::Error>(discovery["introspection_endpoint"].as_str().unwrap_or_default().to_string())
        });
        let url = match url.await {
            Ok(u) if !u.is_empty() => u.clone(),
            Ok(_) => return refused("the issuer names no introspection endpoint; set mcp.oauth.introspection_url".into()),
            // Not cached: the issuer may be back next time.
            Err(e) => return (Err(format!("discovery: {e}")), Duration::ZERO),
        };
        let req = self.http.post(url).basic_auth(&self.oidc.client_id, Some(&self.oidc.client_secret)).header("accept", "application/json");
        let res = match req.form(&[("token", token), ("token_type_hint", "access_token")]).send().await.and_then(|r| r.error_for_status()) {
            Ok(r) => r,
            Err(e) => return (Err(format!("introspection: {e}")), Duration::ZERO),
        };
        let Ok(mut c) = res.json::<Value>().await else { return refused("introspection: not JSON".into()) };
        if c["active"] != Value::Bool(true) {
            return refused("token not active".into());
        }
        let left = match c.get("exp").map(Value::as_u64) {
            None => VERDICT,
            Some(Some(exp)) if exp > crate::auth::now() => Duration::from_secs(exp - crate::auth::now()),
            _ => return refused("token expired".into()),
        };
        // The issuer's own endpoint vouches for the token; it need not repeat its name.
        if c.get("iss").is_none() {
            c["iss"] = json!(self.oidc.issuer);
        }
        (self.accept(&c), left)
    }
}

/// RFC 9728: which authorization server issues tokens for /mcp. 404 when OAuth is not configured.
pub async fn metadata(State(s): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    match &s.auth {
        Auth::Form(f) => f.mcp_oauth.as_ref().map(|v| Json(v.metadata())).ok_or_else(|| ApiError::not_found("oauth")),
        _ => Err(ApiError::not_found("oauth")),
    }
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use jsonwebtoken::{EncodingKey, Header};

    use super::*;
    use crate::auth::now;

    /// A signing key and its public half as a JWK.
    fn key(kid: &str) -> (EncodingKey, Value) {
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &aws_lc_rs::rand::SystemRandom::new()).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref()).unwrap();
        let point = pair.public_key().as_ref();
        let jwk = json!({ "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": kid, "x": URL_SAFE_NO_PAD.encode(&point[1..33]), "y": URL_SAFE_NO_PAD.encode(&point[33..]) });
        (EncodingKey::from_ec_der(pkcs8.as_ref()), jwk)
    }

    fn sign(key: &EncodingKey, kid: &str, claims: Value) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(kid.into());
        jsonwebtoken::encode(&header, &claims, key).unwrap()
    }

    #[tokio::test]
    async fn takes_only_tokens_the_issuer_signed_for_this_resource() {
        use axum::routing::get;
        let (ours, jwk) = key("k1");
        let (theirs, _) = key("k1");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let discovery = json!({ "jwks_uri": format!("{issuer}/keys") });
        // A key of an unknown kind sits beside the good one.
        let set = json!({ "keys": [{ "kty": "XYZ", "kid": "k0" }, jwk] });
        let app = axum::Router::new().route("/.well-known/openid-configuration", get(move || async move { Json(discovery) })).route("/keys", get(move || async move { Json(set) }));
        tokio::spawn(async move { axum::serve(listener, app).await });

        let oidc: OidcConfig = toml::from_str(&format!("issuer = '{issuer}/'\nclient_id = 'ottla'\nclient_secret = 's'\nredirect_url = 'x'")).unwrap();
        let v = Verifier::new(OauthConfig { resource: "https://ottla.example.com/mcp".into(), audiences: None, api: false, introspect: false, introspection_url: None }, oidc);
        let claims = |patch: Value| {
            let mut c = json!({ "iss": issuer, "aud": "https://ottla.example.com/mcp", "exp": now() + 300, "sub": "1", "preferred_username": "amy", "groups": ["ops"] });
            c.as_object_mut().unwrap().extend(patch.as_object().unwrap().clone());
            c
        };

        assert_eq!(v.verify(&sign(&ours, "k1", claims(json!({})))).await.unwrap(), ("amy".to_string(), vec!["ops".to_string()]));
        assert_eq!(v.verify(&sign(&ours, "k1", claims(json!({ "aud": ["other", "https://ottla.example.com/mcp/"] })))).await.unwrap().0, "amy");
        assert_eq!(v.verify(&sign(&ours, "k1", claims(json!({ "aud": "ottla" })))).await.unwrap_err(), "audience mismatch");
        assert_eq!(v.verify(&sign(&ours, "k1", claims(json!({ "iss": "https://elsewhere" })))).await.unwrap_err(), "issuer mismatch");
        assert!(v.verify(&sign(&ours, "k1", claims(json!({ "exp": now() - 300 })))).await.is_err());
        assert!(v.verify(&sign(&theirs, "k1", claims(json!({})))).await.is_err());
        assert_eq!(v.verify(&sign(&ours, "k9", claims(json!({})))).await.unwrap_err(), "no key of the issuer matches");
        let shared = jsonwebtoken::encode(&Header::new(Algorithm::HS256), &claims(json!({})), &EncodingKey::from_secret(b"guess").unwrap()).unwrap();
        assert!(v.verify(&shared).await.unwrap_err().contains("not accepted"));
        assert!(v.verify("ottla_abc").await.is_err());
    }

    #[tokio::test]
    async fn opaque_tokens_are_asked_about_and_the_answer_reused() {
        use axum::routing::post;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let me = issuer.clone();
        let introspect = move |headers: axum::http::HeaderMap, body: String| async move {
            count.fetch_add(1, Ordering::SeqCst);
            // ottla:s
            assert_eq!(headers["authorization"], "Basic b3R0bGE6cw==");
            let token = body.split('&').find_map(|p| p.strip_prefix("token=")).unwrap_or_default().to_string();
            let c = |patch: Value| {
                let mut c = json!({ "active": true, "aud": "https://ottla.example.com/mcp", "exp": now() + 300, "preferred_username": "amy", "groups": ["ops"] });
                c.as_object_mut().unwrap().extend(patch.as_object().unwrap().clone());
                c
            };
            Json(match token.as_str() {
                "good" => c(json!({})),
                "named" => c(json!({ "iss": me })),
                "foreign" => c(json!({ "iss": "https://elsewhere" })),
                "other-aud" => c(json!({ "aud": "someone-else" })),
                "old" => c(json!({ "exp": now() - 5 })),
                _ => json!({ "active": false }),
            })
        };
        tokio::spawn(async move { axum::serve(listener, axum::Router::new().route("/introspect", post(introspect))).await });
        let oidc: OidcConfig = toml::from_str(&format!("issuer = '{issuer}'\nclient_id = 'ottla'\nclient_secret = 's'\nredirect_url = 'x'")).unwrap();
        let cfg = |introspect| OauthConfig { resource: "https://ottla.example.com/mcp".into(), audiences: None, api: false, introspect, introspection_url: Some(format!("{issuer}/introspect")) };
        let v = Verifier::new(cfg(true), oidc.clone());
        assert_eq!(v.verify("good").await.unwrap(), ("amy".to_string(), vec!["ops".to_string()]));
        assert_eq!(v.verify("good").await.unwrap().0, "amy");
        assert_eq!(asked.load(Ordering::SeqCst), 1, "the verdict is reused");
        assert_eq!(v.verify("named").await.unwrap().0, "amy");
        assert_eq!(v.verify("foreign").await.unwrap_err(), "issuer mismatch");
        assert_eq!(v.verify("other-aud").await.unwrap_err(), "audience mismatch");
        assert_eq!(v.verify("old").await.unwrap_err(), "token expired");
        assert_eq!(v.verify("revoked").await.unwrap_err(), "token not active");
        // Off unless asked for.
        assert!(Verifier::new(cfg(false), oidc).verify("good").await.is_err());
    }

    #[tokio::test]
    async fn github_tokens_must_be_of_this_app() {
        use axum::routing::{get, post};
        let check = |headers: axum::http::HeaderMap, Json(b): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Basic b3R0bGE6cw==");
            match b["access_token"].as_str() {
                Some("gho_ours") => (axum::http::StatusCode::OK, Json(json!({ "app": { "client_id": "ottla" } }))),
                Some("gho_lying") => (axum::http::StatusCode::OK, Json(json!({ "app": { "client_id": "other" } }))),
                _ => (axum::http::StatusCode::NOT_FOUND, Json(json!({}))),
            }
        };
        let ours = |h: axum::http::HeaderMap| async move { h["authorization"] == "Bearer gho_ours" || h["authorization"] == "Bearer gho_lying" };
        let user = move |h: axum::http::HeaderMap| async move { if ours(h).await { Ok(Json(json!({ "login": "amy" }))) } else { Err(axum::http::StatusCode::UNAUTHORIZED) } };
        let app = axum::Router::new()
            .route("/applications/ottla/token", post(check))
            .route("/user", get(user))
            .route("/user/orgs", get(|| async { Json(json!([{ "login": "acme" }])) }))
            .route("/user/teams", get(|| async { Json(json!([])) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let oidc: OidcConfig = toml::from_str(&format!("provider = 'github'\napi_url = '{api}'\nclient_id = 'ottla'\nclient_secret = 's'\nredirect_url = 'x'")).unwrap();
        let v = Verifier::new(OauthConfig { resource: "https://ottla.example.com/mcp".into(), audiences: None, api: false, introspect: false, introspection_url: None }, oidc);
        assert_eq!(v.verify("gho_ours").await.unwrap(), ("amy".to_string(), vec!["acme".to_string()]));
        assert_eq!(v.verify("gho_theirs").await.unwrap_err(), "not a token of this app");
        assert_eq!(v.verify("gho_lying").await.unwrap_err(), "not a token of this app");
        assert_eq!(v.metadata()["authorization_servers"], json!(["https://github.com"]));
    }

    #[test]
    fn the_metadata_url_follows_the_resource_path() {
        let at = |resource: &str| OauthConfig { resource: resource.into(), audiences: None, api: false, introspect: false, introspection_url: None }.metadata_url();
        assert_eq!(at("https://ottla.example.com/mcp"), "https://ottla.example.com/.well-known/oauth-protected-resource/mcp");
        assert_eq!(at("https://example.com/kafka/mcp/"), "https://example.com/.well-known/oauth-protected-resource/kafka/mcp");
        assert!(OauthConfig { resource: "ottla/mcp".into(), audiences: None, api: false, introspect: false, introspection_url: None }.validate().is_err());
    }
}
