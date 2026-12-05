//! Remote MCP server at `/mcp` (Streamable HTTP, JSON responses, no server-initiated messages).
//!
//! Tools run the REST handlers themselves, so they pass the same authentication, RBAC, masking
//! and audit. Sign in with a session cookie, an API token, or (see [`crate::oauth`]) an access token of the OIDC issuer. The tools that change things are
//! offered only with `[mcp] write = true`, and none of them deletes a topic, a group or records.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::api::{self, MessagesQuery};
use crate::auth::{Access, Auth};
use crate::error::ApiError;
use crate::state::AppState;

const VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];
/// Most records one `read_messages` call returns; previews, like the message viewer's list.
const MAX_MESSAGES: usize = 200;

#[derive(Deserialize)]
pub struct Request {
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

fn described(name: &str, description: &str, annotations: Value, properties: Value, required: &[&str]) -> Value {
    json!({ "name": name, "description": description, "annotations": annotations,
            "inputSchema": { "type": "object", "properties": properties, "required": required } })
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    described(name, description, json!({ "readOnlyHint": true }), properties, required)
}

/// `destructive`: it can undo or override what was there, not only add to it.
fn write_tool(name: &str, description: &str, destructive: bool, properties: Value, required: &[&str]) -> Value {
    described(name, description, json!({ "readOnlyHint": false, "destructiveHint": destructive }), properties, required)
}

const WRITE_TOOLS: [&str; 4] = ["create_topic", "produce_message", "alter_topic_config", "reset_consumer_group_offsets"];

fn write_tools() -> Vec<Value> {
    let cluster = json!({ "type": "string", "description": "Cluster name from list_clusters" });
    let topic = json!({ "type": "string" });
    vec![
        write_tool(
            "create_topic",
            "Creates a topic.",
            false,
            json!({ "cluster": cluster, "name": topic, "partitions": { "type": "integer" }, "replicationFactor": { "type": "integer" }, "configs": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Topic configs, e.g. cleanup.policy" } }),
            &["cluster", "name", "partitions", "replicationFactor"],
        ),
        write_tool(
            "produce_message",
            "Writes one record to a topic and returns its partition and offset.",
            false,
            json!({
                "cluster": cluster, "topic": topic,
                "partition": { "type": "integer", "description": "By key when absent" },
                "key": { "type": "string", "description": "Text in keySerde; no key when absent" },
                "value": { "type": "string", "description": "Text in valueSerde; a tombstone when absent" },
                "headers": { "type": "array", "items": { "type": "object", "properties": { "key": { "type": "string" }, "value": { "type": "string" } }, "required": ["key"] } },
                "keySerde": { "type": "string" }, "valueSerde": { "type": "string", "description": "string (default), base64, hex, int64, uuid, schema-registry, ..." }
            }),
            &["cluster", "topic"],
        ),
        write_tool(
            "alter_topic_config",
            "Sets or resets config entries of a topic; the entries not named keep their values.",
            true,
            json!({ "cluster": cluster, "topic": topic, "changes": { "type": "object", "additionalProperties": { "type": ["string", "null"] }, "description": "Config name to its new value; null resets it to the default" } }),
            &["cluster", "topic", "changes"],
        ),
        write_tool(
            "reset_consumer_group_offsets",
            "Moves a group's committed offsets on one topic and returns the new offset of each partition. Kafka refuses while the group has members.",
            true,
            json!({
                "cluster": cluster, "group": { "type": "string" }, "topic": topic,
                "partitions": { "type": "array", "items": { "type": "integer" }, "description": "All when absent" },
                "to": { "type": "string", "enum": ["earliest", "latest", "offset", "timestamp", "shift"] },
                "value": { "type": "integer", "description": "For offset, timestamp (epoch milliseconds) and shift (relative, may be negative)" }
            }),
            &["cluster", "group", "topic", "to"],
        ),
    ]
}

fn tools(write: bool) -> Value {
    let mut all = read_tools();
    if write {
        all.extend(write_tools());
    }
    all.into()
}

pub(crate) fn read_tools() -> Vec<Value> {
    let cluster = json!({ "type": "string", "description": "Cluster name from list_clusters" });
    vec![
        tool("list_clusters", "Kafka clusters this server manages.", json!({}), &[]),
        tool("cluster_overview", "Brokers, controller and counts of a cluster.", json!({ "cluster": cluster }), &["cluster"]),
        tool(
            "list_topics",
            "Topics of a cluster with partition, replication and message counts. Paged.",
            json!({ "cluster": cluster, "q": { "type": "string", "description": "Name contains" }, "page": { "type": "integer" }, "size": { "type": "integer" }, "internal": { "type": "boolean" } }),
            &["cluster"],
        ),
        tool("describe_topic", "Partitions of a topic: leader, replicas, ISR, offsets.", json!({ "cluster": cluster, "topic": { "type": "string" } }), &["cluster", "topic"]),
        tool("topic_config", "Config entries of a topic and where each value comes from.", json!({ "cluster": cluster, "topic": { "type": "string" } }), &["cluster", "topic"]),
        tool("list_consumer_groups", "Consumer groups of a cluster with type and state.", json!({ "cluster": cluster }), &["cluster"]),
        tool(
            "describe_consumer_group",
            "Members, offsets and lag of a group; for a share group the offsets are share-partition start offsets.",
            json!({ "cluster": cluster, "group": { "type": "string" } }),
            &["cluster", "group"],
        ),
        tool(
            "read_messages",
            "Reads up to 200 records of a topic. Keys and values are previews cut at 2 KB. Returns a cursor for the next page.",
            json!({
                "cluster": cluster, "topic": { "type": "string" },
                "mode": { "type": "string", "enum": ["backward", "forward"], "description": "backward (default) is newest first" },
                "partitions": { "type": "string", "description": "Comma-separated ids; all when absent" },
                "offset": { "type": "integer" }, "timestamp": { "type": "integer", "description": "Epoch milliseconds" },
                "cursor": { "type": "string", "description": "partition:offset,... from a previous call" },
                "limit": { "type": "integer" },
                "filter": { "type": "string", "description": "CEL over key, value, keyText, valueText, headers, partition, offset, timestamp" },
                "keySerde": { "type": "string" }, "valueSerde": { "type": "string", "description": "string (default), base64, hex, int64, avro-embedded, msgpack, protobuf-raw, schema-registry, ..." }
            }),
            &["cluster", "topic"],
        ),
        tool("list_schemas", "Schema Registry subjects with their latest version.", json!({ "cluster": cluster, "q": { "type": "string" }, "page": { "type": "integer" } }), &["cluster"]),
        tool("get_schema", "Every version of a subject and its compatibility level.", json!({ "cluster": cluster, "subject": { "type": "string" } }), &["cluster", "subject"]),
    ]
}

fn arg<T: DeserializeOwned>(args: &Value) -> Result<T, ApiError> {
    serde_json::from_value(args.clone()).map_err(|e| ApiError::bad_request(format!("arguments: {e}")))
}

fn text(args: &Value, key: &str) -> Result<String, ApiError> {
    args.get(key).and_then(Value::as_str).map(str::to_string).ok_or_else(|| ApiError::bad_request(format!("arguments: {key} is required")))
}

fn value<T: serde::Serialize>(Json(v): Json<T>) -> Value {
    serde_json::to_value(v).unwrap_or_default()
}

pub(crate) async fn call(s: &Arc<AppState>, a: &Access, name: &str, args: &Value) -> Result<Value, ApiError> {
    let st = || State(s.clone());
    let c = || text(args, "cluster");
    if WRITE_TOOLS.contains(&name) && !s.mcp_write {
        return Err(ApiError::bad_request(format!("{name} is off; the server's configuration needs [mcp] write = true")));
    }
    Ok(match name {
        "create_topic" => {
            api::admin::create_topic(st(), a.clone(), Path(c()?), Json(arg(args)?)).await?;
            json!("created")
        }
        "produce_message" => value(api::produce::produce(st(), a.clone(), Path((c()?, text(args, "topic")?)), Json(arg(args)?)).await?),
        "alter_topic_config" => {
            let changes = arg(args.get("changes").unwrap_or(&Value::Null))?;
            api::admin::alter_topic_config(st(), a.clone(), Path((c()?, text(args, "topic")?)), Json(changes)).await?;
            json!("altered")
        }
        "reset_consumer_group_offsets" => value(api::admin::reset_offsets(st(), a.clone(), Path((c()?, text(args, "group")?)), Json(arg(args)?)).await?),
        "list_clusters" => value(api::clusters(st(), a.clone()).await),
        "cluster_overview" => value(api::overview(st(), a.clone(), Path(c()?)).await?),
        "list_topics" => value(api::topics(st(), a.clone(), Path(c()?), Query(arg(args)?), Query(arg(args)?)).await?),
        "describe_topic" => value(api::topic(st(), a.clone(), Path((c()?, text(args, "topic")?))).await?),
        "topic_config" => value(api::admin::topic_config(st(), a.clone(), Path((c()?, text(args, "topic")?))).await?),
        "list_consumer_groups" => value(api::groups(st(), a.clone(), Path(c()?)).await?),
        "describe_consumer_group" => value(api::group(st(), a.clone(), Path((c()?, text(args, "group")?))).await?),
        "read_messages" => {
            let q: MessagesQuery = arg(args)?;
            let (messages, done) = api::collect_messages(s, a, &c()?, &text(args, "topic")?, q, MAX_MESSAGES, false).await?;
            let cursor = done.as_ref().map(|d| d.cursor.iter().map(|(p, o)| format!("{p}:{o}")).collect::<Vec<_>>().join(","));
            json!({ "messages": messages, "more": done.as_ref().is_some_and(|d| d.more), "cursor": cursor, "partial": done.is_some_and(|d| d.partial) })
        }
        "list_schemas" => value(api::schemas::list(st(), a.clone(), Path(c()?), Query(arg(args)?), Query(arg(args)?)).await?),
        "get_schema" => value(api::schemas::detail(st(), a.clone(), Path((c()?, text(args, "subject")?))).await?),
        other => return Err(ApiError::bad_request(format!("unknown tool {other}"))),
    })
}

fn result(id: Value, result: Value) -> Response {
    Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })).into_response()
}

fn error(id: Value, code: i32, message: &str) -> Response {
    Json(json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })).into_response()
}

pub async fn post(State(s): State<Arc<AppState>>, a: Result<Access, ApiError>, Json(req): Json<Request>) -> Response {
    let a = match (a, &s.auth) {
        (Ok(a), _) => a,
        // Tells an OAuth client where to learn how to get a token.
        (Err(e), Auth::Form(crate::auth::FormAuth { mcp_oauth: Some(v), .. })) => {
            let challenge = axum::http::HeaderValue::from_str(&v.challenge()).unwrap_or(axum::http::HeaderValue::from_static("Bearer"));
            return ([(axum::http::header::WWW_AUTHENTICATE, challenge)], e).into_response();
        }
        (Err(e), _) => return e.into_response(),
    };
    // Notifications carry no id and get no body.
    let Some(id) = req.id else { return StatusCode::ACCEPTED.into_response() };
    match req.method.as_str() {
        "initialize" => {
            let asked = req.params.get("protocolVersion").and_then(Value::as_str).unwrap_or_default();
            let version = VERSIONS.iter().find(|v| **v == asked).unwrap_or(&VERSIONS[0]);
            result(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "ottla", "version": env!("CARGO_PKG_VERSION") },
                    "instructions": if s.mcp_write { "Kafka clusters: read them, and create topics, produce, alter topic configs and reset group offsets. Start with list_clusters." } else { "Read-only access to Kafka clusters. Start with list_clusters." }
                }),
            )
        }
        "ping" => result(id, json!({})),
        "tools/list" => result(id, json!({ "tools": tools(s.mcp_write) })),
        "tools/call" => {
            let name = req.params.get("name").and_then(Value::as_str).unwrap_or_default();
            let args = req.params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            // A failed tool is a result the model can read and react to, not a protocol error.
            let (text, failed) = match call(&s, &a, name, &args).await {
                Ok(v) => (v.to_string(), false),
                Err(e) => (e.message().to_string(), true),
            };
            result(id, json!({ "content": [{ "type": "text", "text": text }], "isError": failed }))
        }
        _ => error(id, -32601, "method not found"),
    }
}

/// No server-initiated stream is offered.
pub async fn get() -> StatusCode {
    StatusCode::METHOD_NOT_ALLOWED
}
