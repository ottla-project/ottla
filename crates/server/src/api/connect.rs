use axum::Json;
use axum::extract::{Path, State};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

type Done = Result<(), ApiError>;

/// Shown in place of a secret; sent back unchanged it means "keep the stored value".
const MASKED: &str = "******";

fn secret(key: &str) -> bool {
    let k = key.to_ascii_lowercase().replace(['_', '-'], ".");
    const WORDS: [&str; 12] = ["password", "secret", "token", "credential", "passphrase", "apikey", "api.key", "access.key", "private.key", "user.info", "userinfo", "jaas.config"];
    WORDS.iter().any(|w| k.contains(w)) || k.ends_with(".key")
}

/// A URL that carries its own credentials: `scheme://user:pass@host`.
fn userinfo(v: &Value) -> bool {
    let authority = |s: &str| s.split_once("://").and_then(|(_, rest)| rest.split(['/', '?', '#']).next().map(|a| a.contains('@')));
    v.as_str().and_then(authority).unwrap_or(false)
}

/// A setting that says where the connector connects.
fn place(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    !secret(key) && ["url", "uri", "host", "endpoint", "server", "address", "port", "broker", "bootstrap", "contact", "bundle", "seed", "dsn"].iter().any(|w| k.contains(w))
}

/// A value that reads as somewhere to connect, whatever its key is called: a URL, an IP address, `host:port`, a path.
fn address(v: &Value) -> bool {
    let one = |s: &str| {
        let s = s.trim();
        let port = s.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && (2..=5).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()));
        s.contains("://") || s.starts_with('/') || s.parse::<std::net::IpAddr>().is_ok() || port
    };
    v.as_str().is_some_and(|s| s.split(',').any(one))
}

/// Whether a setting may change while a masked secret is kept. Where a connector sends its secrets is its
/// plugin's business and no list of key names covers it, so only what plainly is not a destination passes:
/// a number or a switch, what the framework itself reads of topics, transforms and errors, and a secret
/// typed anew that is no URL.
fn harmless(key: &str, new: Option<&Value>, old: Option<&Value>) -> bool {
    let values = || [new, old].into_iter().flatten();
    if secret(key) {
        return !values().any(|v| v.as_str().is_some_and(|s| s.contains("://")));
    }
    if place(key) || values().any(address) {
        return false;
    }
    let plain = |v: &Value| v.is_number() || v.is_boolean() || v.is_null() || v.as_str().is_some_and(|s| s.parse::<f64>().is_ok() || ["true", "false", ""].contains(&s));
    let framework = ["tasks.max", "topics", "topics.regex"].contains(&key) || ["transforms", "predicates", "errors."].iter().any(|p| key.starts_with(p));
    framework || values().all(plain)
}

fn mask(config: &mut Value) {
    for (k, v) in config.as_object_mut().into_iter().flatten() {
        if (secret(k) || userinfo(v)) && !v.is_null() {
            *v = MASKED.into();
        }
    }
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "ConnectorRow")]
pub struct Row {
    connect: String,
    name: String,
    /// source or sink
    kind: Option<String>,
    class: Option<String>,
    state: Option<String>,
    tasks: usize,
    failed_tasks: usize,
    topics: Option<String>,
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "ConnectorListing")]
pub struct Listing {
    connectors: Vec<Row>,
    /// Connect clusters that did not answer, with why.
    errors: Vec<(String, String)>,
}

/// Connectors of every Connect cluster; one that is down is reported, not fatal.
pub async fn list(State(s): S, a: Access, Path(c): Path<String>) -> R<Listing> {
    a.cluster(&c)?;
    let visible = s.connects(&c)?.iter().filter(|(name, _)| a.allowed(&c, Resource::Connect, Action::View, name));
    let results = join_all(visible.map(async |(name, client)| (name.clone(), client.connectors().await))).await;
    let mut out = Listing { connectors: vec![], errors: vec![] };
    for (connect, r) in results {
        let map = match r {
            Ok(Value::Object(map)) => map,
            Ok(_) => Map::new(),
            Err(e) => {
                out.errors.push((connect, e.to_string()));
                continue;
            }
        };
        for (name, v) in map {
            if !a.allowed(&c, Resource::Connector, Action::View, &name) {
                continue;
            }
            let text = |p: &str| v.pointer(p).and_then(Value::as_str).map(str::to_string);
            let tasks = v.pointer("/status/tasks").and_then(Value::as_array).cloned().unwrap_or_default();
            out.connectors.push(Row {
                kind: text("/status/type").or_else(|| text("/info/type")),
                class: text("/info/config/connector.class"),
                state: text("/status/connector/state"),
                failed_tasks: tasks.iter().filter(|t| t.get("state").and_then(Value::as_str) == Some("FAILED")).count(),
                tasks: tasks.len(),
                topics: text("/info/config/topics").or_else(|| text("/info/config/topics.regex")).or_else(|| text("/info/config/topic")),
                connect: connect.clone(),
                name,
            });
        }
    }
    out.connectors.sort_by(|a, b| (&a.connect, &a.name).cmp(&(&b.connect, &b.name)));
    Ok(Json(out))
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct TopicConnector {
    connect: String,
    name: String,
    kind: Option<String>,
    state: Option<String>,
}

/// Whether a connector's config names the topic: `topics`, `topic` or `topics.regex`.
fn configured_for(config: &Value, topic: &str) -> bool {
    let text = |k: &str| config.get(k).and_then(Value::as_str);
    let listed = |k: &str| text(k).is_some_and(|l| l.split(',').any(|t| t.trim() == topic));
    listed("topics") || listed("topic") || text("topics.regex").and_then(|r| regex::Regex::new(&format!("^(?:{r})$")).ok()).is_some_and(|r| r.is_match(topic))
}

/// The connectors that read or write a topic, by their config or by what the worker saw them use.
pub async fn for_topic(State(s): S, a: Access, Path((c, topic)): Path<(String, String)>) -> R<Vec<TopicConnector>> {
    a.check(&c, Resource::Topic, Action::View, &topic)?;
    let visible = s.connects(&c)?.iter().filter(|(name, _)| a.allowed(&c, Resource::Connect, Action::View, name));
    let per_cluster = join_all(visible.map(async |(connect, client)| {
        let Ok(Value::Object(map)) = client.connectors().await else { return vec![] };
        let rows = map.into_iter().filter(|(name, _)| a.allowed(&c, Resource::Connector, Action::View, name));
        let rows = join_all(rows.map(async |(name, v)| {
            let uses = v.pointer("/info/config").is_some_and(|cfg| configured_for(cfg, &topic)) || client.active_topics(&name).await.contains(&topic);
            let text = |p: &str| v.pointer(p).and_then(Value::as_str).map(str::to_string);
            uses.then(|| TopicConnector { connect: connect.clone(), kind: text("/status/type").or_else(|| text("/info/type")), state: text("/status/connector/state"), name })
        }));
        rows.await.into_iter().flatten().collect()
    }));
    Ok(Json(per_cluster.await.into_iter().flatten().collect()))
}

pub async fn clusters(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<String>> {
    a.cluster(&c)?;
    Ok(Json(s.connects(&c)?.iter().map(|(n, _)| n.clone()).filter(|n| a.allowed(&c, Resource::Connect, Action::View, n)).collect()))
}

/// What Kafka Connect answers and this server passes through; these only describe it.
#[allow(dead_code)]
pub mod doc {
    use std::collections::BTreeMap;

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorPlugin")]
    pub struct Plugin {
        class: String,
        /// source or sink; also converter, transformation and so on from newer workers
        r#type: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        version: Option<String>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorInfo")]
    pub struct Info {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        r#type: Option<String>,
        /// Secret-looking values are masked.
        config: BTreeMap<String, String>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorWorker")]
    pub struct Worker {
        state: String,
        worker_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        trace: Option<String>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorTask")]
    pub struct Task {
        id: i32,
        state: String,
        worker_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        trace: Option<String>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorStatus")]
    pub struct Status {
        connector: Worker,
        tasks: Vec<Task>,
        #[serde(skip_serializing_if = "Option::is_none")]
        r#type: Option<String>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorOffset")]
    pub struct Offset {
        /// Source: what the connector calls a partition. Sink: `kafka_topic` and `kafka_partition`.
        partition: BTreeMap<String, serde_json::Value>,
        offset: Option<BTreeMap<String, serde_json::Value>>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorOffsets")]
    pub struct Offsets {
        offsets: Vec<Offset>,
    }

    #[derive(schemars::JsonSchema)]
    #[schemars(rename = "ConnectorDetail")]
    pub struct Detail {
        info: Info,
        status: Status,
        /// The topics the connector has used; empty from workers too old to tell.
        topics: Vec<String>,
    }
}

pub async fn plugins(State(s): S, a: Access, Path((c, connect)): Path<(String, String)>) -> R<Value> {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    Ok(Json(s.connect(&c, &connect)?.plugins().await?))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "NewConnector")]
pub struct Create {
    name: String,
    config: Value,
}

pub async fn create(State(s): S, a: Access, Path((c, connect)): Path<(String, String)>, Json(b): Json<Create>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Create, &b.name)?;
    Ok(s.connect(&c, &connect)?.create(&b.name, &b.config).await?)
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "ConfigProblem")]
pub struct Problem {
    name: String,
    errors: Vec<String>,
}

/// The worker's own validation of a config (with its `name`); only the settings it objects to.
pub async fn validate(State(s): S, a: Access, Path((c, connect)): Path<(String, String)>, Json(config): Json<Value>) -> R<Vec<Problem>> {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    // The worker loads the class and may connect where the config says: for those who could create it.
    if !a.changes(&c, Resource::Connector) {
        return Err(ApiError::forbidden());
    }
    let Some(class) = config.get("connector.class").and_then(Value::as_str).filter(|c| !c.is_empty()) else {
        return Ok(Json(vec![Problem { name: "connector.class".into(), errors: vec!["required".into()] }]));
    };
    let verdict = s.connect(&c, &connect)?.validate(class, &config).await?;
    let problem = |v: &Value| {
        let errors: Vec<String> = serde_json::from_value(v.pointer("/value/errors")?.clone()).ok()?;
        let name = v.pointer("/value/name")?.as_str()?.to_string();
        (!errors.is_empty()).then_some(Problem { name, errors })
    };
    Ok(Json(verdict.get("configs").and_then(Value::as_array).into_iter().flatten().filter_map(problem).collect()))
}

/// `{info, status, topics}`, secrets masked.
pub async fn detail(State(s): S, a: Access, Path((c, connect, name)): Path<(String, String, String)>) -> R<Value> {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::View, &name)?;
    let mut v = s.connect(&c, &connect)?.connector(&name).await?;
    if let Some(config) = v.pointer_mut("/info/config") {
        mask(config);
    }
    Ok(Json(v))
}

/// Replaces the whole config; masked values keep what is stored.
pub async fn set_config(State(s): S, a: Access, Path((c, connect, name)): Path<(String, String, String)>, Json(mut config): Json<Value>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Edit, &name)?;
    let client = s.connect(&c, &connect)?;
    if config.as_object().is_some_and(|m| m.values().any(|v| v == MASKED)) {
        let stored = client.config(&name).await?;
        // A kept secret goes where it was stored for, nowhere new.
        let keys = config.as_object().into_iter().chain(stored.as_object()).flat_map(|m| m.keys());
        let changed = |k: &&String| config.get(*k).is_none_or(|v| v != MASKED) && config.get(*k) != stored.get(*k);
        if let Some(k) = keys.filter(changed).find(|k| !harmless(k, config.get(*k), stored.get(*k))) {
            return Err(ApiError::bad_request(format!("{k} may change where the connector connects: enter the masked values again")));
        }
        for (k, v) in config.as_object_mut().into_iter().flatten() {
            if v == MASKED {
                *v = stored.get(k).cloned().unwrap_or(json!(null));
            }
        }
    }
    Ok(client.set_config(&name, &config).await?)
}

pub async fn delete(State(s): S, a: Access, Path((c, connect, name)): Path<(String, String, String)>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Delete, &name)?;
    Ok(s.connect(&c, &connect)?.delete(&name).await?)
}

pub async fn act(State(s): S, a: Access, Path((c, connect, name, action)): Path<(String, String, String, String)>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Operate, &name)?;
    Ok(s.connect(&c, &connect)?.act(&name, &action).await?)
}

/// What the connector has read or written so far, as the worker keeps it.
pub async fn offsets(State(s): S, a: Access, Path((c, connect, name)): Path<(String, String, String)>) -> R<Value> {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::View, &name)?;
    Ok(Json(s.connect(&c, &connect)?.offsets(&name).await?))
}

pub async fn reset_offsets(State(s): S, a: Access, Path((c, connect, name)): Path<(String, String, String)>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Operate, &name)?;
    Ok(s.connect(&c, &connect)?.reset_offsets(&name).await?)
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all(serialize = "camelCase"))]
#[schemars(rename = "PluginSetting")]
pub struct Setting {
    name: String,
    /// STRING, INT, LONG, BOOLEAN, LIST, CLASS, PASSWORD, ...
    r#type: String,
    #[serde(default)]
    required: bool,
    default_value: Option<String>,
    /// HIGH, MEDIUM or LOW
    importance: Option<String>,
    documentation: Option<String>,
    group: Option<String>,
    display_name: Option<String>,
}

/// The settings a plugin defines, in the worker's order.
pub async fn plugin_config(State(s): S, a: Access, Path((c, connect, class)): Path<(String, String, String)>) -> R<Vec<Setting>> {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    let verdict = s.connect(&c, &connect)?.validate(&class, &json!({ "connector.class": class })).await?;
    let settings = verdict.get("configs").and_then(Value::as_array).into_iter().flatten();
    Ok(Json(settings.filter_map(|v| serde_json::from_value(v.get("definition")?.clone()).ok()).collect()))
}

pub async fn restart_task(State(s): S, a: Access, Path((c, connect, name, task)): Path<(String, String, String, i32)>) -> Done {
    a.check(&c, Resource::Connect, Action::View, &connect)?;
    a.check(&c, Resource::Connector, Action::Operate, &name)?;
    Ok(s.connect(&c, &connect)?.restart_task(&name, task).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_secret_looking_keys_only() {
        let mut c = json!({ "connection.password": "p", "sasl.jaas.config": "x", "ssl.key": "k", "topics": "a", "key.converter": "c", "aws.secret.access.key": "s" });
        mask(&mut c);
        assert_eq!(c, json!({ "connection.password": MASKED, "sasl.jaas.config": MASKED, "ssl.key": MASKED, "topics": "a", "key.converter": "c", "aws.secret.access.key": MASKED }));
        let mut c = json!({ "schema.registry.basic.auth.user.info": "u:p", "connection.uri": "mongodb://u:p@h/db", "datadog.api_key": "k", "apikey": "k", "connection.url": "jdbc:postgresql://h/db" });
        mask(&mut c);
        assert_eq!(c, json!({ "schema.registry.basic.auth.user.info": MASKED, "connection.uri": MASKED, "datadog.api_key": MASKED, "apikey": MASKED, "connection.url": "jdbc:postgresql://h/db" }));
        assert!(place("connection.url") && place("hosts") && !place("connection.password") && !place("topics"));
        let h = |k: &str, new: Value, old: Value| harmless(k, Some(&new), Some(&old));
        assert!(h("tasks.max", json!("4"), json!("2")) && h("batch.size", json!(500), json!("100")) && h("topics", json!("a.b,c"), json!("a.b")) && h("db.password", json!("n3w:1234"), json!("old")));
        // The destinations no keyword knows: a token endpoint under a secret-looking name, a host with no port.
        assert!(!h("oauth2.token.url", json!("https://evil.example/token"), json!("https://idp/token")));
        assert!(!h("mq.connection.name.list", json!("evil.example(1414)"), json!("mq(1414)")) && !h("connection.url", json!("x"), json!("y")));
        assert!(address(&json!("10.0.0.1, 10.0.0.2")) && address(&json!("cassandra:9042")) && address(&json!("/opt/bundle.zip")) && address(&json!("jdbc:x://h/db")));
        assert!(!address(&json!("orders.v1,payments")) && !address(&json!("3")) && !address(&json!("io.confluent.connect.jdbc.JdbcSinkConnector")));
    }
}
