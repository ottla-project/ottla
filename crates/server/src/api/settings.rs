//! The configuration in effect, read-only and without secrets.

use std::time::Duration;

use axum::Json;
use axum::extract::State;
use ottla_kafka::{KafkaBackend, KrafkaBackend};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{R, S};
use crate::auth::Access;
use crate::config::{AuthConfig, ClusterConfig, Config};
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::{AppState, Shared};

fn endpoint(e: &ottla_integr::Endpoint) -> Value {
    json!({ "url": e.url, "username": e.username })
}

pub fn cluster(c: &ClusterConfig) -> Value {
    use ottla_kafka::security::Sasl;
    let sasl = c.security.sasl.as_ref().map(|s| match s {
        Sasl::Plain { username, .. } => json!({ "mechanism": "plain", "username": username }),
        Sasl::ScramSha256 { username, .. } => json!({ "mechanism": "scram-sha-256", "username": username }),
        Sasl::ScramSha512 { username, .. } => json!({ "mechanism": "scram-sha-512", "username": username }),
        Sasl::Oauthbearer { .. } => json!({ "mechanism": "oauthbearer" }),
        Sasl::AwsMskIam { region, .. } => json!({ "mechanism": "aws-msk-iam", "region": region }),
    });
    json!({
        "name": c.name, "bootstrap": c.bootstrap, "sasl": sasl, "tls": c.security.tls.is_some(),
        "messageBytesPerSec": c.message_bytes_per_sec, "maskingRules": c.masking.len(),
        "schemaRegistry": c.schema_registry.as_ref().map(endpoint),
        "connect": c.connect.iter().map(|k| json!({ "name": k.name, "url": k.endpoint.url })).collect::<Vec<_>>(),
        "ksql": c.ksql.as_ref().map(endpoint),
        "metrics": c.metrics.as_ref().map(|m| json!({ "port": m.port, "path": m.path, "tls": m.tls, "username": m.username })),
    })
}

/// Everything but the clusters, which are filtered per caller.
pub fn global(cfg: &Config) -> Value {
    let auth = match &cfg.auth {
        AuthConfig::Disabled => json!({ "type": "disabled" }),
        AuthConfig::Form { users, session_ttl_hours, secure_cookie, session_file, tokens, oidc, ldap } => json!({
            "ldap": ldap.as_ref().map(|l| json!({ "url": l.url, "bindDn": l.bind_dn, "activeDirectory": l.active_directory, "userBase": l.user_base, "groupBase": l.group_base })),
            "oidc": oidc.as_ref().map(|o| json!({ "issuer": o.issuer, "clientId": o.client_id, "provider": format!("{:?}", o.provider).to_lowercase(), "scopes": o.scopes(), "usernameClaim": o.username_claim(), "groupsClaim": o.groups_claim() })),
            "type": "form", "users": users.iter().map(|u| &u.name).collect::<Vec<_>>(), "tokens": tokens.iter().map(|t| &t.name).collect::<Vec<_>>(),
            "sessionTtlHours": session_ttl_hours, "secureCookie": secure_cookie, "sessionFile": session_file,
        }),
    };
    let roles: Vec<Value> = cfg.roles.iter().map(|r| json!({
        "name": r.name, "subjects": r.subjects, "clusters": r.clusters,
        "permissions": r.permissions.iter().map(|p| json!({ "resource": format!("{:?}", p.resource), "actions": p.actions, "pattern": p.pattern })).collect::<Vec<_>>(),
    })).collect();
    json!({
        "listen": cfg.listen, "dynamicConfig": cfg.dynamic_config, "auth": auth, "roles": roles,
        "stats": { "intervalSecs": cfg.stats.interval_secs },
        "odd": cfg.odd.as_ref().map(|o| json!({ "url": o.url, "topics": o.topics, "intervalSecs": o.interval_secs })),
        "metrics": { "pushgateway": cfg.metrics.pushgateway.as_ref().map(|p| json!({ "url": p.endpoint.url, "job": p.job })), "remoteWrite": cfg.metrics.remote_write.as_ref().map(|e| &e.url) },
        "audit": { "console": cfg.audit.console.unwrap_or(true), "cluster": cfg.audit.cluster, "topic": cfg.audit.topic },
    })
}

/// For callers who may view the application config of at least one cluster; they see those clusters.
pub async fn get(State(s): S, a: Access) -> R<Value> {
    let clusters: Vec<Value> = s.configs().filter(|c| a.sees_cluster(&c.name) && a.allowed(&c.name, Resource::ApplicationConfig, Action::View, "")).map(cluster).collect();
    if clusters.is_empty() {
        return Err(ApiError::forbidden());
    }
    let mut out = s.settings.clone();
    out["clusters"] = clusters.into();
    Ok(Json(out))
}

/// The configuration file as text, for the editor.
#[derive(Serialize, schemars::JsonSchema)]
pub struct ConfigFile {
    path: String,
    text: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ConfigText {
    text: String,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct ConfigCheck {
    /// Why the text is not a usable configuration.
    error: Option<String>,
    clusters: Vec<ClusterCheck>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct ClusterCheck {
    name: String,
    /// Why the cluster could not be reached; absent when it answered.
    error: Option<String>,
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Applied {
    /// The listen address changed, which only a restart picks up.
    restart_needed: bool,
}

/// Editing is opt-in (`dynamic_config = true`), needs sign-in to be configured, and is for whoever may
/// edit every cluster's application config: the file holds everyone's roles, and secrets where they are
/// not `${ENV}` references.
fn editor(s: &AppState, a: &Access, action: &str) -> Result<(), ApiError> {
    if !s.dynamic_config {
        return Err(ApiError::bad_request("editing is off; set dynamic_config = true in the configuration file"));
    }
    if matches!(s.auth, crate::auth::Auth::Disabled) {
        return Err(ApiError::bad_request("editing the configuration needs sign-in; add an [auth] block to the file"));
    }
    let allowed = a.config_admin();
    a.audit("ApplicationConfig", action, allowed);
    allowed.then_some(()).ok_or_else(ApiError::forbidden)
}

pub async fn config(State(s): S, a: Access) -> R<ConfigFile> {
    editor(&s, &a, "view")?;
    let path = Config::path();
    let text = std::fs::read_to_string(&path).map_err(|e| ApiError::bad_request(format!("{}: {e}", path.display())))?;
    Ok(Json(ConfigFile { path: path.display().to_string(), text }))
}

/// How long a cluster gets to answer a check.
const CHECK_TIMEOUT: Duration = Duration::from_secs(8);

async fn reach(c: &ClusterConfig) -> Option<String> {
    let connect = async {
        let b = KrafkaBackend::connect(&c.bootstrap, &c.security).await?;
        b.cluster().await.map(drop)
    };
    match tokio::time::timeout(CHECK_TIMEOUT, connect).await {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(_) => Some(format!("no answer within {} s", CHECK_TIMEOUT.as_secs())),
    }
}

/// Parses the text as the server would at startup, then tries each cluster in it.
pub async fn check(State(s): S, a: Access, Json(b): Json<ConfigText>) -> R<ConfigCheck> {
    editor(&s, &a, "view")?;
    let cfg = match Config::from_text(&b.text) {
        Ok(cfg) => cfg,
        Err(e) => return Ok(Json(ConfigCheck { error: Some(format!("{e:#}")), clusters: vec![] })),
    };
    let reached = futures_util::future::join_all(cfg.clusters.iter().map(async |c| ClusterCheck { name: c.name.clone(), error: reach(c).await })).await;
    let error = AppState::new(cfg).err().map(|e| format!("{e:#}"));
    Ok(Json(ConfigCheck { error, clusters: reached }))
}

/// Writes the file (the previous one stays beside it as `.bak`) and puts it in effect.
pub async fn apply(State(shared): State<Shared>, a: Access, Json(b): Json<ConfigText>) -> R<Applied> {
    let current = shared.get();
    editor(&current, &a, "edit")?;
    let bad = |e: anyhow::Error| ApiError::bad_request(format!("{e:#}"));
    let next = AppState::new(Config::from_text(&b.text).map_err(bad)?).map_err(bad)?;
    let path = Config::path();
    let io = |e: std::io::Error| ApiError::bad_request(format!("{}: {e}", path.display()));
    let tmp = path.with_extension("toml.tmp");
    // Owner-only like the sessions: the file can hold secrets.
    crate::auth::write_private(&tmp, b.text.as_bytes()).map_err(io)?;
    if path.exists() {
        std::fs::copy(&path, path.with_extension("toml.bak")).map_err(io)?;
    }
    std::fs::rename(&tmp, &path).map_err(io)?;
    let restart_needed = next.listen != current.listen;
    shared.replace(next);
    Ok(Json(Applied { restart_needed }))
}
