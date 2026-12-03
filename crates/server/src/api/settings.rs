//! The configuration in effect, read-only and without secrets.

use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

use super::{R, S};
use crate::auth::Access;
use crate::config::{AuthConfig, ClusterConfig, Config};
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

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
        "listen": cfg.listen, "auth": auth, "roles": roles,
        "stats": { "intervalSecs": cfg.stats.interval_secs },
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
