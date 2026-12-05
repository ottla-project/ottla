//! Tokens for managed Kafka that takes its cloud's IAM over OAUTHBEARER: Google Cloud Managed Service for
//! Apache Kafka and Azure Event Hubs.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde_json::{Value, json};

type Res<T> = Result<T, String>;

#[derive(Debug, Clone)]
pub(crate) enum Source {
    Gcp { credentials_file: Option<String> },
    Azure { scope: String, tenant_id: Option<String>, client_id: Option<String>, client_secret: Option<String> },
}

/// Where the clouds answer; the tests point these at stand-ins.
#[derive(Debug, Clone)]
pub(crate) struct Hosts {
    gcp_metadata: String,
    azure_authority: String,
    azure_imds: String,
}

impl Default for Hosts {
    fn default() -> Self {
        let env = |k: &str, or: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| or.into());
        Self {
            gcp_metadata: format!("http://{}", env("GCE_METADATA_HOST", "metadata.google.internal")),
            azure_authority: env("AZURE_AUTHORITY_HOST", "https://login.microsoftonline.com").trim_end_matches('/').to_string(),
            azure_imds: "http://169.254.169.254".into(),
        }
    }
}

/// A source and the token it last gave, kept until shortly before it runs out.
pub(crate) struct Tokens {
    source: Source,
    hosts: Hosts,
    held: tokio::sync::Mutex<Option<(String, Instant)>>,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// An OAuth token reply; Azure's metadata service writes `expires_in` as a string.
fn granted(v: &Value) -> Res<(String, u64)> {
    let token = v["access_token"].as_str().ok_or_else(|| format!("no access_token in the reply: {}", v["error_description"].as_str().or(v["error"].as_str()).unwrap_or("unexpected reply")))?;
    let life = v["expires_in"].as_u64().or_else(|| v["expires_in"].as_str()?.parse().ok()).unwrap_or(300);
    Ok((token.to_string(), life))
}

async fn reply(req: reqwest::RequestBuilder) -> Res<String> {
    let res = req.timeout(Duration::from_secs(10)).send().await.map_err(|e| e.to_string())?;
    let (status, text) = (res.status(), res.text().await.map_err(|e| e.to_string())?);
    if status.is_success() { Ok(text) } else { Err(format!("{status}: {}", text.chars().take(300).collect::<String>())) }
}

fn parsed(text: &str) -> Res<Value> {
    serde_json::from_str(text).map_err(|e| format!("unexpected reply: {e}"))
}

/// What Google's Kafka expects as the bearer token: the access token wrapped with who it is for.
fn gcp_frame(access: &str, email: &str, iat: u64, exp: u64) -> String {
    let b64 = |s: &str| URL_SAFE_NO_PAD.encode(s);
    format!("{}.{}.{}", b64(r#"{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}"#), b64(&format!(r#"{{"exp":{exp},"iss":"Google","iat":{iat},"sub":{}}}"#, json!(email))), b64(access))
}

#[derive(Deserialize)]
struct ServiceAccount {
    client_email: String,
    private_key: String,
    token_uri: String,
}

impl Tokens {
    pub fn new(source: Source) -> Self {
        Self { source, hosts: Hosts::default(), held: Default::default() }
    }

    async fn gcp(&self, file: Option<&str>) -> Res<(String, u64)> {
        let http = reqwest::Client::new();
        let ((access, life), email) = match file.map(str::to_string).or_else(|| std::env::var("GOOGLE_APPLICATION_CREDENTIALS").ok().filter(|v| !v.is_empty())) {
            // A service account key: sign a request for a token with it.
            Some(path) => {
                let sa: ServiceAccount =
                    serde_json::from_str(&tokio::fs::read_to_string(&path).await.map_err(|e| format!("{path}: {e}"))?).map_err(|e| format!("{path}: not a service account key: {e}"))?;
                let claims = json!({ "iss": sa.client_email, "scope": "https://www.googleapis.com/auth/cloud-platform", "aud": sa.token_uri, "iat": now(), "exp": now() + 3600 });
                let key = jsonwebtoken::EncodingKey::from_rsa_pem(sa.private_key.as_bytes()).map_err(|e| format!("{path}: private_key: {e}"))?;
                let assertion = jsonwebtoken::encode(&jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256), &claims, &key).map_err(|e| e.to_string())?;
                let form = [("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"), ("assertion", assertion.as_str())];
                (granted(&parsed(&reply(http.post(&sa.token_uri).form(&form)).await?)?)?, sa.client_email)
            }
            // The machine's or the pod's own identity.
            None => {
                let at = |what: &str| http.get(format!("{}/computeMetadata/v1/instance/service-accounts/default/{what}", self.hosts.gcp_metadata)).header("Metadata-Flavor", "Google");
                (granted(&parsed(&reply(at("token")).await?)?)?, reply(at("email")).await?.trim().to_string())
            }
        };
        Ok((gcp_frame(&access, &email, now(), now() + life), life))
    }

    async fn azure(&self, scope: &str, tenant: Option<&str>, client: Option<&str>, secret: Option<&str>) -> Res<(String, u64)> {
        let http = reqwest::Client::new();
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let (tenant, client) = (tenant.map(str::to_string).or_else(|| env("AZURE_TENANT_ID")), client.map(str::to_string).or_else(|| env("AZURE_CLIENT_ID")));
        let federated = env("AZURE_FEDERATED_TOKEN_FILE");
        let text = match (&tenant, &client, secret, &federated) {
            (Some(t), Some(c), Some(secret), _) => {
                let form = [("grant_type", "client_credentials"), ("client_id", c.as_str()), ("client_secret", secret), ("scope", scope)];
                reply(http.post(format!("{}/{t}/oauth2/v2.0/token", self.hosts.azure_authority)).form(&form)).await?
            }
            // Workload identity: the pod's projected token stands in for a secret.
            (Some(t), Some(c), None, Some(path)) => {
                let assertion = tokio::fs::read_to_string(path).await.map_err(|e| format!("{path}: {e}"))?;
                let form = [
                    ("grant_type", "client_credentials"),
                    ("client_id", c.as_str()),
                    ("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"),
                    ("client_assertion", assertion.trim()),
                    ("scope", scope),
                ];
                reply(http.post(format!("{}/{t}/oauth2/v2.0/token", self.hosts.azure_authority)).form(&form)).await?
            }
            // A managed identity, the user-assigned one when client_id names it.
            _ => {
                let mut query = vec![("api-version", "2018-02-01"), ("resource", scope.trim_end_matches("/.default"))];
                if let Some(c) = &client {
                    query.push(("client_id", c));
                }
                reply(http.get(format!("{}/metadata/identity/oauth2/token", self.hosts.azure_imds)).header("Metadata", "true").query(&query)).await?
            }
        };
        granted(&parsed(&text)?)
    }

    pub async fn token(&self) -> Res<String> {
        let mut held = self.held.lock().await;
        if let Some((token, until)) = &*held
            && Instant::now() < *until
        {
            return Ok(token.clone());
        }
        let (token, life) = match &self.source {
            Source::Gcp { credentials_file } => self.gcp(credentials_file.as_deref()).await.map_err(|e| format!("gcp-iam: {e}"))?,
            Source::Azure { scope, tenant_id, client_id, client_secret } => {
                self.azure(scope, tenant_id.as_deref(), client_id.as_deref(), client_secret.as_deref()).await.map_err(|e| format!("azure-iam: {e}"))?
            }
        };
        // Asked for again a minute early, or halfway through a short life.
        *held = Some((token.clone(), Instant::now() + Duration::from_secs(life.saturating_sub(60).max(life / 2))));
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::{Form, Query};
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use axum::{Json, Router};

    use super::*;

    // A throwaway key made for this test.
    const PRIVATE: &str = "-----BEGIN PRIVATE KEY-----\nMIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDbBwaVL6xJDTws\nbpw8MglFzQsA0iONu4DoqaBNNxdxvLzjxmuqDJpephWsw9jatcG1SZvdHBkOR+pe\nR7ZP2gl6P2g6egqcoIv/K5kOFMnfQHSHLzeiKGSCgH/ya5a2Vo9eIWJ/bwxYWJ61\ne4H++ERLKvBKc3+cPzLJG58CZuok3IwhrfToM0m4a2Jtj9MGHIZLW0PccSl6O1Ql\nLt3fUz3sVBQ9/ScbzN2L3UqRylrOtMiO2JDiI3IuPGIEEorXV6kgXT/PPinvlK3B\nFn60PT7iCsF0QsCnXi8Gh6l1apq295E9RoUFn5G8JJgFaQ6wUVcWf6PeEixC/cyd\nApD1u0VtAgMBAAECggEAEiJtSESHtQ6xo5N5lRRRfI7YW+DfjQ3Fbmi+UIEAtxaO\nOc+vvLHJcDpmbgT90Jye5WCAVVjNDEfRCa2nVHTe4a5xS0eCgcBbMa04QW21idSq\nMUKBY92IoN4nJHkFo/gxFkqY/1MVnb+h+FsPAtTRwWV/OrLVvH07umHykujWzGay\nb1KFIhHziTZGPRDcazrLNBM7d4Ub3O8z8W/j0MUBS9t9GiD29taE3ok2qI8QmGT1\nBRdrW3yrAIPX783bJ3Eq7kVjFUOO7sms5/BRmA0BXCn+OBMbZN/tPqUfQa9YSnQf\nlCwUp/zHBaiJ5XAc66soZF0U4cStzCFx6KTbkG2IMQKBgQDtwsjrNHes6Ox+M+o2\nHb327xLWNWXlmYDhyCTRudgGc7DtlNewyDTCK0hoJ040gzHpkxQ8hvz+QE+Z2+Ji\n6YTwsmY7K1R8OjJtJPDRTqzX0jhXpCXURIoK39A034uWawNAef2d9VaM1fs5fV5J\nVDBW8vjqj1RG/prLOMCRfvvqKQKBgQDr1FkxtptWVVvVBoIelQql1ulYaQAU2K5j\n9Z2QSWSRWHCn6MuVDJtKIwBhSFky1KpVD9QhA6Pk19xDgcBIAyH8nxw3tkpGlTv1\nKGYtVARJKH7Zd1qyl8eUAj7vGCKH4Ud/fsYNbLQpZxsyg8ObwCj0hh+SUkb+ejra\nu3aNmZ+xpQKBgQDqWNdYnXpn/506N0le1anrvnE+mZs51zdlU7SW0yrOETIOumpu\nYKc/yxGvNy6qK7YCl2mWzyaGJDVRXZ2iCLFz3SNOpsK7P1F8qrCCXZ2XjCjkmXJ/\n6p51YW0C8GPReuDVqGgGTU9luXPJknxgoo6S5SHbcDKNV16Td/i2cAc1IQKBgCUn\nVkoLv9tRJV+hX9yblIreGfMwz695F7ht2L4DohF4An+hoHlB/DEo5IVvFYZ5lMBD\n9yKgZTDHhU8pYPa3b6JSGur4ECmgl0qfa8GWa/puo9V1BVf/q5S46dtXTRFlP5Np\nkKBK0PN46AMEWUvvcURc4Rp3VfH/pcgSIrJaUpt1AoGBAKCHrUMlcO2orNeBMe3z\nHPDbTER0mYQGRfVUTJNIfJh9gj5ih+9XZDgrBB8yuhREJYhKQzSg2WOyokyhruvd\n1NAIA9hUDqofUEMGZ4Yp0+31sz+P788dzb3VKN8Q6o2Ij5nsXNMEbW/6u+d8ST1O\nfEJ4D3QXbxicCXQZplfJ29T7\n-----END PRIVATE KEY-----\n";
    const PUBLIC: &str = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA2wcGlS+sSQ08LG6cPDIJ\nRc0LANIjjbuA6KmgTTcXcby848ZrqgyaXqYVrMPY2rXBtUmb3RwZDkfqXke2T9oJ\nej9oOnoKnKCL/yuZDhTJ30B0hy83oihkgoB/8muWtlaPXiFif28MWFietXuB/vhE\nSyrwSnN/nD8yyRufAmbqJNyMIa306DNJuGtibY/TBhyGS1tD3HEpejtUJS7d31M9\n7FQUPf0nG8zdi91KkcpazrTIjtiQ4iNyLjxiBBKK11epIF0/zz4p75StwRZ+tD0+\n4grBdELAp14vBoepdWqatveRPUaFBZ+RvCSYBWkOsFFXFn+j3hIsQv3MnQKQ9btF\nbQIDAQAB\n-----END PUBLIC KEY-----\n";

    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        url
    }

    fn tokens(source: Source, url: &str) -> Tokens {
        Tokens { source, hosts: Hosts { gcp_metadata: url.into(), azure_authority: url.into(), azure_imds: url.into() }, held: Default::default() }
    }

    fn parts(token: &str) -> Vec<String> {
        token.split('.').map(|p| String::from_utf8(URL_SAFE_NO_PAD.decode(p).unwrap()).unwrap()).collect()
    }

    type Fields = HashMap<String, String>;

    #[tokio::test]
    async fn gcp_wraps_the_metadata_token_and_keeps_it() {
        // The layout of Google's managed-kafka-auth-login-handler.
        assert_eq!(gcp_frame("ya29.x", "a@b.iam", 10, 20), "eyJ0eXAiOiJKV1QiLCJhbGciOiJHT09HX09BVVRIMl9UT0tFTiJ9.eyJleHAiOjIwLCJpc3MiOiJHb29nbGUiLCJpYXQiOjEwLCJzdWIiOiJhQGIuaWFtIn0.eWEyOS54");
        let asked = Arc::new(AtomicUsize::new(0));
        let n = asked.clone();
        let flavored = |h: &HeaderMap| assert_eq!(h["Metadata-Flavor"], "Google");
        let app = Router::new()
            .route(
                "/computeMetadata/v1/instance/service-accounts/default/token",
                get(move |h: HeaderMap| {
                    flavored(&h);
                    n.fetch_add(1, Ordering::SeqCst);
                    async { Json(json!({ "access_token": "ya29.meta", "expires_in": 3599, "token_type": "Bearer" })) }
                }),
            )
            .route("/computeMetadata/v1/instance/service-accounts/default/email", get(|| async { "kafka@proj.iam.gserviceaccount.com\n" }));
        let t = tokens(Source::Gcp { credentials_file: None }, &serve(app).await);
        let p = parts(&t.token().await.unwrap());
        let claims: Value = serde_json::from_str(&p[1]).unwrap();
        assert_eq!(
            (p[0].as_str(), p[2].as_str(), &claims["sub"], &claims["iss"]),
            (r#"{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}"#, "ya29.meta", &json!("kafka@proj.iam.gserviceaccount.com"), &json!("Google"))
        );
        assert_eq!(claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(), 3599);
        t.token().await.unwrap();
        assert_eq!(asked.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn gcp_signs_for_a_token_with_a_service_account_key() {
        let app = Router::new().route(
            "/token",
            post(|Form(f): Form<Fields>| async move {
                assert_eq!(f["grant_type"], "urn:ietf:params:oauth:grant-type:jwt-bearer");
                let mut v = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
                v.validate_aud = false;
                let claims = jsonwebtoken::decode::<Value>(&f["assertion"], &jsonwebtoken::DecodingKey::from_rsa_pem(PUBLIC.as_bytes()).unwrap(), &v).unwrap().claims;
                assert_eq!((&claims["iss"], &claims["scope"]), (&json!("sa@proj.iam.gserviceaccount.com"), &json!("https://www.googleapis.com/auth/cloud-platform")));
                assert!(claims["aud"].as_str().unwrap().ends_with("/token"));
                Json(json!({ "access_token": "ya29.key", "expires_in": 3600 }))
            }),
        );
        let url = serve(app).await;
        let path = std::env::temp_dir().join(format!("ottla-sa-{}.json", std::process::id()));
        std::fs::write(&path, json!({ "client_email": "sa@proj.iam.gserviceaccount.com", "private_key": PRIVATE, "token_uri": format!("{url}/token") }).to_string()).unwrap();
        let t = tokens(Source::Gcp { credentials_file: Some(path.to_string_lossy().into()) }, &url);
        let p = parts(&t.token().await.unwrap());
        std::fs::remove_file(&path).ok();
        assert_eq!(p[2], "ya29.key");
        assert!(p[1].contains(r#""sub":"sa@proj.iam.gserviceaccount.com""#));
    }

    #[tokio::test]
    async fn azure_asks_with_a_secret_or_as_a_managed_identity() {
        const SCOPE: &str = "https://ns.servicebus.windows.net/.default";
        let app = Router::new()
            .route(
                "/tenant-1/oauth2/v2.0/token",
                post(|Form(f): Form<Fields>| async move {
                    assert_eq!((f["grant_type"].as_str(), f["client_id"].as_str(), f["scope"].as_str()), ("client_credentials", "app-1", SCOPE));
                    if f["client_secret"] == "s3cret" {
                        Ok(Json(json!({ "access_token": "by-secret", "expires_in": 3599 })))
                    } else {
                        Err((axum::http::StatusCode::UNAUTHORIZED, Json(json!({ "error": "invalid_client", "error_description": "AADSTS7000215: Invalid client secret" }))))
                    }
                }),
            )
            .route(
                "/metadata/identity/oauth2/token",
                get(|h: HeaderMap, Query(q): Query<Fields>| async move {
                    assert_eq!(
                        (h["Metadata"].to_str().unwrap(), q["resource"].as_str(), q["api-version"].as_str(), q.get("client_id").map(String::as_str)),
                        ("true", "https://ns.servicebus.windows.net", "2018-02-01", Some("uami-1"))
                    );
                    Json(json!({ "access_token": "by-identity", "expires_in": "86399" }))
                }),
            );
        let url = serve(app).await;
        let azure = |client: &str, secret: Option<&str>, tenant: Option<&str>| {
            tokens(Source::Azure { scope: SCOPE.into(), tenant_id: tenant.map(Into::into), client_id: Some(client.into()), client_secret: secret.map(Into::into) }, &url)
        };
        assert_eq!(azure("app-1", Some("s3cret"), Some("tenant-1")).token().await.unwrap(), "by-secret");
        assert!(azure("app-1", Some("wrong"), Some("tenant-1")).token().await.unwrap_err().contains("AADSTS7000215"));
        assert_eq!(azure("uami-1", None, None).token().await.unwrap(), "by-identity");
    }
}
