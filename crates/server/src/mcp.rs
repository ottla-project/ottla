//! Remote MCP server at `/mcp` (Streamable HTTP, JSON responses, no server-initiated messages).
//!
//! Tools are read-only and run the REST handlers themselves, so they pass the same
//! authentication, RBAC, masking and audit. Sign in with a session cookie or an API token.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::api::{self, MessagesQuery};
use crate::auth::Access;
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

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({ "name": name, "description": description, "annotations": { "readOnlyHint": true },
            "inputSchema": { "type": "object", "properties": properties, "required": required } })
}

fn tools() -> Value {
    let cluster = json!({ "type": "string", "description": "Cluster name from list_clusters" });
    json!([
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
        tool("describe_consumer_group", "Members, offsets and lag of a group; for a share group the offsets are share-partition start offsets.", json!({ "cluster": cluster, "group": { "type": "string" } }), &["cluster", "group"]),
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
    ])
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

async fn call(s: &Arc<AppState>, a: &Access, name: &str, args: &Value) -> Result<Value, ApiError> {
    let st = || State(s.clone());
    let c = || text(args, "cluster");
    Ok(match name {
        "list_clusters" => value(api::clusters(st(), a.clone()).await),
        "cluster_overview" => value(api::overview(st(), a.clone(), Path(c()?)).await?),
        "list_topics" => value(api::topics(st(), a.clone(), Path(c()?), Query(arg(args)?)).await?),
        "describe_topic" => value(api::topic(st(), a.clone(), Path((c()?, text(args, "topic")?))).await?),
        "topic_config" => value(api::admin::topic_config(st(), a.clone(), Path((c()?, text(args, "topic")?))).await?),
        "list_consumer_groups" => value(api::groups(st(), a.clone(), Path(c()?)).await?),
        "describe_consumer_group" => value(api::group(st(), a.clone(), Path((c()?, text(args, "group")?))).await?),
        "read_messages" => {
            let q: MessagesQuery = arg(args)?;
            let (messages, done) = api::collect_messages(s, a, &c()?, &text(args, "topic")?, q, MAX_MESSAGES).await?;
            let cursor = done.as_ref().map(|d| d.cursor.iter().map(|(p, o)| format!("{p}:{o}")).collect::<Vec<_>>().join(","));
            json!({ "messages": messages, "more": done.as_ref().is_some_and(|d| d.more), "cursor": cursor, "partial": done.is_some_and(|d| d.partial) })
        }
        "list_schemas" => value(api::schemas::list(st(), a.clone(), Path(c()?), Query(arg(args)?)).await?),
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

pub async fn post(State(s): State<Arc<AppState>>, a: Access, Json(req): Json<Request>) -> Response {
    // Notifications carry no id and get no body.
    let Some(id) = req.id else { return StatusCode::ACCEPTED.into_response() };
    match req.method.as_str() {
        "initialize" => {
            let asked = req.params.get("protocolVersion").and_then(Value::as_str).unwrap_or_default();
            let version = VERSIONS.iter().find(|v| **v == asked).unwrap_or(&VERSIONS[0]);
            result(id, json!({
                "protocolVersion": version,
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "ottla", "version": env!("CARGO_PKG_VERSION") },
                "instructions": "Read-only access to Kafka clusters. Start with list_clusters."
            }))
        }
        "ping" => result(id, json!({})),
        "tools/list" => result(id, json!({ "tools": tools() })),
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
