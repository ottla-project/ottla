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

/// All four hints, since an absent one reads as the worst case. No tool reaches past the configured clusters.
fn described(name: &str, description: &str, [read_only, destructive, idempotent]: [bool; 3], properties: Value, required: &[&str]) -> Value {
    json!({ "name": name, "description": description,
            "annotations": { "readOnlyHint": read_only, "destructiveHint": destructive, "idempotentHint": idempotent, "openWorldHint": false },
            "inputSchema": { "type": "object", "properties": properties, "required": required } })
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    described(name, description, [true, false, true], properties, required)
}

/// `destructive`: it can undo or override what was there, not only add to it.
/// `idempotent`: the same call again changes nothing more.
fn write_tool(name: &str, description: &str, destructive: bool, idempotent: bool, properties: Value, required: &[&str]) -> Value {
    described(name, description, [false, destructive, idempotent], properties, required)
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
            false,
            json!({ "cluster": cluster, "name": topic, "partitions": { "type": "integer" }, "replicationFactor": { "type": "integer" }, "configs": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Topic configs, e.g. cleanup.policy" } }),
            &["cluster", "name", "partitions", "replicationFactor"],
        ),
        write_tool(
            "produce_message",
            "Writes one record to a topic and returns its partition and offset.",
            // On a compacted topic it replaces the key's record, and a tombstone removes it.
            true,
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
            true,
            json!({ "cluster": cluster, "topic": topic, "changes": { "type": "object", "additionalProperties": { "type": ["string", "null"] }, "description": "Config name to its new value; null resets it to the default" } }),
            &["cluster", "topic", "changes"],
        ),
        write_tool(
            "reset_consumer_group_offsets",
            "Moves a group's committed offsets on one topic and returns the new offset of each partition. Kafka refuses while the group has members.",
            true,
            // `shift` moves again on every call.
            false,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Shared;
    use axum::extract::FromRequestParts;

    /// Nothing listens at the bootstrap address: what these tests expect is decided before Kafka is asked.
    fn shared(write: bool) -> Shared {
        let text = format!(
            r#"
            [auth]
            type = "proxy"
            user_header = "x-user"
            [mcp]
            write = {write}
            [[clusters]]
            name = "c"
            bootstrap = "127.0.0.1:1"
            [clusters.schema_registry]
            url = "http://127.0.0.1:1"
            [[roles]]
            name = "viewer"
            subjects = ["user:bob"]
            clusters = ["c"]
            [[roles.permissions]]
            resource = "topic"
            actions = ["view"]
            "#
        );
        Shared::new(AppState::new(crate::config::Config::from_text(&text).unwrap()).unwrap())
    }

    async fn rpc(s: &Shared, user: &str, method: &str, params: Value) -> Value {
        let (mut parts, ()) = axum::http::Request::builder().header("x-user", user).body(()).unwrap().into_parts();
        let access = Access::from_request_parts(&mut parts, s).await;
        let req = Request { id: Some(json!(1)), method: method.into(), params };
        let body = post(State(s.get()), access, Json(req)).await.into_body();
        serde_json::from_slice(&axum::body::to_bytes(body, usize::MAX).await.unwrap()).unwrap()
    }

    /// The text of a tool call that must fail.
    async fn refusal(s: &Shared, user: &str, name: &str, args: Value) -> String {
        let r = rpc(s, user, "tools/call", json!({ "name": name, "arguments": args })).await;
        assert_eq!(r["result"]["isError"], true, "{name}: {r}");
        r["result"]["content"][0]["text"].as_str().unwrap().to_string()
    }

    async fn listed(s: &Shared) -> Vec<Value> {
        rpc(s, "bob", "tools/list", json!({})).await["result"]["tools"].as_array().unwrap().clone()
    }

    fn name(tool: &Value) -> &str {
        tool["name"].as_str().unwrap()
    }

    /// Valid arguments for every tool.
    fn args() -> Value {
        json!({ "cluster": "c", "topic": "t", "group": "g", "subject": "s", "name": "t", "partitions": 1, "replicationFactor": 1, "changes": {}, "to": "earliest" })
    }

    fn args_for(tool: &str) -> Value {
        let mut a = args();
        if tool == "reset_consumer_group_offsets" {
            a["partitions"] = json!([0]);
        } else if tool != "create_topic" {
            a.as_object_mut().unwrap().remove("partitions");
        }
        a
    }

    #[tokio::test]
    async fn every_tool_states_all_four_hints() {
        // readOnly, destructive, idempotent, openWorld
        let hints = |t: &Value| ["readOnlyHint", "destructiveHint", "idempotentHint", "openWorldHint"].map(|h| t["annotations"][h].as_bool().unwrap_or_else(|| panic!("{}: {h}", name(t))));
        let tools = listed(&shared(true)).await;
        assert_eq!(tools.len(), 14);
        for t in &tools {
            let want = match name(t) {
                "create_topic" => [false, false, false, false],
                "produce_message" | "reset_consumer_group_offsets" => [false, true, false, false],
                "alter_topic_config" => [false, true, true, false],
                _ => [true, false, true, false],
            };
            assert_eq!(hints(t), want, "{}", name(t));
        }
    }

    #[tokio::test]
    async fn tools_that_write_are_neither_listed_nor_run_unless_turned_on() {
        let off = shared(false);
        let tools = listed(&off).await;
        assert_eq!(tools.len(), 10);
        assert!(tools.iter().all(|t| t["annotations"]["readOnlyHint"] == true));
        for t in WRITE_TOOLS {
            assert!(refusal(&off, "bob", t, args_for(t)).await.contains("[mcp] write = true"), "{t}");
        }
        let on = listed(&shared(true)).await;
        let writes: Vec<&str> = on.iter().filter(|t| t["annotations"]["readOnlyHint"] == false).map(name).collect();
        assert_eq!(writes, WRITE_TOOLS);
    }

    #[tokio::test]
    async fn tools_keep_to_the_callers_role() {
        let s = shared(true);
        for t in WRITE_TOOLS {
            assert_eq!(refusal(&s, "bob", t, args_for(t)).await, ApiError::forbidden().message(), "{t}");
        }
        // To someone without a role the cluster does not exist, whichever tool asks.
        for t in listed(&s).await.iter().map(name).filter(|t| *t != "list_clusters") {
            assert_eq!(refusal(&s, "eve", t, args_for(t)).await, ApiError::not_found("cluster c").message(), "{t}");
        }
        let clusters = async |user| rpc(&s, user, "tools/call", json!({ "name": "list_clusters" })).await["result"]["content"][0]["text"].clone();
        assert_eq!(clusters("eve").await, "[]");
        assert!(clusters("bob").await.as_str().unwrap().contains("\"c\""));
    }

    #[tokio::test]
    async fn a_missing_required_argument_is_named() {
        let s = shared(true);
        for t in &listed(&s).await {
            for key in t["inputSchema"]["required"].as_array().unwrap().iter().map(|k| k.as_str().unwrap()) {
                let mut a = args_for(name(t));
                a.as_object_mut().unwrap().remove(key);
                let text = refusal(&s, "bob", name(t), a).await;
                assert!(text.starts_with("arguments: "), "{} without {key}: {text}", name(t));
            }
        }
        assert_eq!(refusal(&s, "bob", "drop_topic", args()).await, "unknown tool drop_topic");
    }
}
