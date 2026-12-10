//! The configuration in effect, read-only and without secrets.

use std::time::Duration;

use axum::Json;
use axum::extract::State;
use ottla_kafka::{KafkaBackend, KrafkaBackend};
use serde::{Deserialize, Serialize};

use super::{R, S};
use crate::auth::Access;
use crate::config::{AuthConfig, ClusterConfig, Config};
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::{AppState, Shared};

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct EndpointSettings {
    url: String,
    username: Option<String>,
}

fn endpoint(e: &ottla_integr::Endpoint) -> EndpointSettings {
    EndpointSettings { url: e.url.clone(), username: e.username.clone() }
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct SaslSettings {
    /// plain, scram-sha-256, scram-sha-512, oauthbearer, aws-msk-iam, gcp-iam or azure-iam
    mechanism: String,
    username: Option<String>,
    region: Option<String>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct ConnectSettings {
    name: String,
    url: String,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct ScrapeSettings {
    port: u16,
    path: String,
    tls: bool,
    username: Option<String>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClusterSettings {
    name: String,
    bootstrap: String,
    sasl: Option<SaslSettings>,
    tls: bool,
    message_bytes_per_sec: u64,
    masking_rules: usize,
    schema_registry: Option<EndpointSettings>,
    /// The registry context record ids are read in; the default one when absent.
    schema_context: Option<String>,
    connect: Vec<ConnectSettings>,
    ksql: Option<EndpointSettings>,
    metrics: Option<ScrapeSettings>,
}

pub fn cluster(c: &ClusterConfig) -> ClusterSettings {
    use ottla_kafka::security::Sasl;
    let sasl = |mechanism: &str, username: Option<&String>, region: Option<String>| SaslSettings { mechanism: mechanism.into(), username: username.cloned(), region };
    ClusterSettings {
        name: c.name.clone(),
        bootstrap: c.bootstrap.clone(),
        sasl: c.security.sasl.as_ref().map(|s| match s {
            Sasl::Plain { username, .. } => sasl("plain", Some(username), None),
            Sasl::ScramSha256 { username, .. } => sasl("scram-sha-256", Some(username), None),
            Sasl::ScramSha512 { username, .. } => sasl("scram-sha-512", Some(username), None),
            Sasl::Oauthbearer { .. } => sasl("oauthbearer", None, None),
            Sasl::AwsMskIam { region, .. } => sasl("aws-msk-iam", None, Some(region.clone())),
            Sasl::GcpIam { .. } => sasl("gcp-iam", None, None),
            Sasl::AzureIam { .. } => sasl("azure-iam", None, None),
        }),
        tls: c.security.tls.is_some(),
        message_bytes_per_sec: c.message_bytes_per_sec,
        masking_rules: c.masking.len(),
        schema_registry: c.schema_registry.as_ref().map(|r| endpoint(&r.endpoint)),
        schema_context: c.schema_registry.as_ref().and_then(|r| r.context.clone()),
        connect: c.connect.iter().map(|k| ConnectSettings { name: k.name.clone(), url: k.endpoint.url.clone() }).collect(),
        ksql: c.ksql.as_ref().map(endpoint),
        metrics: c.metrics.as_ref().map(|m| ScrapeSettings { port: m.port, path: m.path.clone(), tls: m.tls, username: m.username.clone() }),
    }
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OidcSettings {
    issuer: String,
    client_id: String,
    provider: String,
    scopes: Vec<String>,
    username_claim: String,
    groups_claim: String,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LdapSettings {
    url: String,
    bind_dn: Option<String>,
    active_directory: bool,
    user_base: String,
    group_base: Option<String>,
}

/// Everything but `type` is null when sign-in is off.
#[derive(Serialize, Clone, Default, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthSettings {
    /// disabled or form
    r#type: String,
    users: Option<Vec<String>>,
    tokens: Option<Vec<String>>,
    session_ttl_hours: Option<u64>,
    secure_cookie: Option<bool>,
    session_file: Option<String>,
    oidc: Option<OidcSettings>,
    ldap: Option<LdapSettings>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct PermissionSettings {
    resource: String,
    actions: Vec<String>,
    pattern: String,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct RoleSettings {
    name: String,
    subjects: Vec<String>,
    clusters: Vec<String>,
    permissions: Vec<PermissionSettings>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StatsSettings {
    interval_secs: u64,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OddSettings {
    url: String,
    topics: String,
    interval_secs: u64,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct PushgatewaySettings {
    url: String,
    job: String,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PushSettings {
    pushgateway: Option<PushgatewaySettings>,
    remote_write: Option<String>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
pub struct AuditSettings {
    console: bool,
    cluster: Option<String>,
    topic: Option<String>,
}

#[derive(Serialize, Clone, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    listen: String,
    dynamic_config: bool,
    auth: AuthSettings,
    roles: Vec<RoleSettings>,
    stats: StatsSettings,
    odd: Option<OddSettings>,
    metrics: PushSettings,
    audit: AuditSettings,
    /// Whether MCP offers the tools that change things.
    mcp_write: bool,
    /// The resource MCP clients get OAuth tokens for, when that is on.
    mcp_oauth: Option<String>,
    /// The ones the caller may view the application config of.
    clusters: Vec<ClusterSettings>,
}

/// Everything but the clusters, which are filtered per caller.
pub fn global(cfg: &Config) -> Settings {
    let auth = match &cfg.auth {
        AuthConfig::Disabled => AuthSettings { r#type: "disabled".into(), ..Default::default() },
        AuthConfig::Proxy { .. } => AuthSettings { r#type: "proxy".into(), ..Default::default() },
        AuthConfig::Form { users, session_ttl_hours, secure_cookie, session_file, tokens, oidc, ldap, .. } => AuthSettings {
            r#type: "form".into(),
            users: Some(users.iter().map(|u| u.name.clone()).collect()),
            tokens: Some(tokens.iter().map(|t| t.name.clone()).collect()),
            session_ttl_hours: Some(*session_ttl_hours),
            secure_cookie: Some(*secure_cookie),
            session_file: session_file.clone(),
            oidc: oidc.as_ref().map(|o| OidcSettings {
                issuer: o.issuer.clone(),
                client_id: o.client_id.clone(),
                provider: format!("{:?}", o.provider).to_lowercase(),
                scopes: o.scopes(),
                username_claim: o.username_claim().into(),
                groups_claim: o.groups_claim().into(),
            }),
            ldap: ldap.as_ref().map(|l| LdapSettings {
                url: l.url.clone(),
                bind_dn: l.bind_dn.clone(),
                active_directory: l.active_directory,
                user_base: l.user_base.clone(),
                group_base: l.group_base.clone(),
            }),
        },
    };
    let roles = cfg.roles.iter().map(|r| RoleSettings {
        name: r.name.clone(),
        subjects: r.subjects.clone(),
        clusters: r.clusters.clone(),
        permissions: r.permissions.iter().map(|p| PermissionSettings { resource: format!("{:?}", p.resource), actions: p.actions.clone(), pattern: p.pattern.clone() }).collect(),
    });
    Settings {
        listen: cfg.listen.clone(),
        dynamic_config: cfg.dynamic_config,
        auth,
        roles: roles.collect(),
        stats: StatsSettings { interval_secs: cfg.stats.interval_secs },
        odd: cfg.odd.as_ref().map(|o| OddSettings { url: o.url.clone(), topics: o.topics.clone(), interval_secs: o.interval_secs }),
        metrics: PushSettings {
            pushgateway: cfg.metrics.pushgateway.as_ref().map(|p| PushgatewaySettings { url: p.endpoint.url.clone(), job: p.job.clone() }),
            remote_write: cfg.metrics.remote_write.as_ref().map(|e| e.url.clone()),
        },
        audit: AuditSettings { console: cfg.audit.console.unwrap_or(true), cluster: cfg.audit.cluster.clone(), topic: cfg.audit.topic.clone() },
        mcp_write: cfg.mcp.write,
        mcp_oauth: cfg.mcp.oauth.as_ref().map(|o| o.resource.clone()),
        clusters: vec![],
    }
}

/// For callers who may view the application config of at least one cluster; they see those clusters.
pub async fn get(State(s): S, a: Access) -> R<Settings> {
    let clusters: Vec<ClusterSettings> = s.configs().filter(|c| a.sees_cluster(&c.name) && a.allowed(&c.name, Resource::ApplicationConfig, Action::View, "")).map(cluster).collect();
    if clusters.is_empty() {
        return Err(ApiError::forbidden());
    }
    let mut out = Settings { clusters, ..s.settings.clone() };
    // The rest names every cluster and everyone in them: whole only for who may view them all.
    if !s.configs().all(|c| a.allowed(&c.name, Resource::ApplicationConfig, Action::View, "")) {
        let names: Vec<String> = out.clusters.iter().map(|c| c.name.clone()).collect();
        out.roles.retain_mut(|r| {
            r.clusters.retain(|c| c == "*" || names.contains(c));
            !r.clusters.is_empty()
        });
        (out.auth.users, out.auth.tokens) = (None, None);
        if out.audit.cluster.as_ref().is_some_and(|c| !names.contains(c)) {
            (out.audit.cluster, out.audit.topic) = (None, None);
        }
    }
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

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Upload {
    /// File name only, e.g. `ca.pem`.
    name: String,
    /// PEM text.
    text: String,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct Uploaded {
    /// Where the file is on the server, for `ca_cert`, `client_cert` or `client_key`.
    path: String,
}

const MAX_PEM: usize = 256 * 1024;

/// A name that stays in the directory it is given to.
fn pem_name(name: &str) -> Result<(), &'static str> {
    let plain = !name.is_empty() && name.len() <= 100 && !name.starts_with('.') && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    let known = [".pem", ".crt", ".cer", ".key"].iter().any(|e| name.ends_with(e));
    if !plain {
        Err("the file name may hold letters, digits, dots, dashes and underscores only")
    } else if !known {
        Err("the file name must end in .pem, .crt, .cer or .key")
    } else {
        Ok(())
    }
}

/// Stores a certificate or key next to the configuration file, in `certs/`, readable by the server's user only.
pub async fn upload(State(s): S, a: Access, Json(b): Json<Upload>) -> R<Uploaded> {
    editor(&s, &a, "upload")?;
    pem_name(&b.name).map_err(ApiError::bad_request)?;
    if b.text.len() > MAX_PEM || !b.text.contains("-----BEGIN ") {
        return Err(ApiError::bad_request("not a PEM file: expected -----BEGIN ...----- text of at most 256 KiB"));
    }
    let dir = Config::path().parent().map(|p| p.join("certs")).ok_or_else(|| ApiError::bad_request("the configuration file has no directory"))?;
    let io = |e: std::io::Error| ApiError::bad_request(format!("{}: {e}", dir.display()));
    std::fs::create_dir_all(&dir).map_err(io)?;
    let path = dir.join(&b.name);
    crate::auth::write_private(&path, b.text.as_bytes()).map_err(|e| ApiError::bad_request(format!("{}: {e}", path.display())))?;
    let path = path.canonicalize().unwrap_or(path);
    Ok(Json(Uploaded { path: path.display().to_string() }))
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

/// The file on the server, as the bound on what submitted text may refer to.
fn on_disk() -> String {
    std::fs::read_to_string(Config::path()).unwrap_or_default()
}

/// `s` with the value of every environment variable the text refers to put back as `${NAME}`, so that
/// neither an echoed name nor an error message gives one out.
fn veiled(s: &str, text: &str) -> String {
    let mut vars: Vec<(String, String)> = crate::config::env_names(text).into_iter().filter_map(|n| Some((std::env::var(&n).ok().filter(|v| !v.is_empty())?, n))).collect();
    // Longest first, so one value inside another does not leave the rest of it showing.
    vars.sort_by_key(|(v, _)| std::cmp::Reverse(v.len()));
    vars.iter().fold(s.to_string(), |s, (value, name)| s.replace(value, &format!("${{{name}}}")))
}

/// Parses the text as the server would at startup, then tries each cluster in it.
pub async fn check(State(s): S, a: Access, Json(b): Json<ConfigText>) -> R<ConfigCheck> {
    editor(&s, &a, "view")?;
    let veil = |s: String| veiled(&s, &b.text);
    let cfg = match Config::from_api_text(&b.text, &on_disk()) {
        Ok(cfg) => cfg,
        Err(e) => return Ok(Json(ConfigCheck { error: Some(veil(format!("{e:#}"))), clusters: vec![] })),
    };
    let reached = futures_util::future::join_all(cfg.clusters.iter().map(async |c| ClusterCheck { name: veil(c.name.clone()), error: reach(c).await.map(veil) })).await;
    let error = AppState::new(cfg).err().map(|e| veil(format!("{e:#}")));
    Ok(Json(ConfigCheck { error, clusters: reached }))
}

/// Writes the file (the previous one stays beside it as `.bak`) and puts it in effect.
pub async fn apply(State(shared): State<Shared>, a: Access, Json(b): Json<ConfigText>) -> R<Applied> {
    let current = shared.get();
    editor(&current, &a, "edit")?;
    let bad = |e: anyhow::Error| ApiError::bad_request(veiled(&format!("{e:#}"), &b.text));
    let cfg = Config::from_api_text(&b.text, &on_disk()).map_err(bad)?;
    // The same bar as the check, held here so nothing gets around it: a cluster that does not answer keeps the file out.
    let down = futures_util::future::join_all(cfg.clusters.iter().map(async |c| reach(c).await.map(|e| format!("{}: {e}", c.name)))).await;
    let down: Vec<String> = down.into_iter().flatten().collect();
    if !down.is_empty() {
        return Err(ApiError::bad_request(veiled(&format!("not reachable: {}", down.join("; ")), &b.text)));
    }
    let next = AppState::new(cfg).map_err(bad)?;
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

#[cfg(test)]
mod tests {
    use super::pem_name;

    #[test]
    fn an_uploaded_name_cannot_leave_its_directory() {
        for ok in ["ca.pem", "client-1.crt", "broker_key.key"] {
            assert!(pem_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "../ca.pem", "a/b.pem", ".pem", "ca.pem.sh", "ca pem.pem", "ottla.toml"] {
            assert!(pem_name(bad).is_err(), "{bad}");
        }
    }
}
