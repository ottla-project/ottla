//! Exports topics (with their schemas' fields) and connectors to an OpenDataDiscovery platform.

use std::time::Duration;

use futures_util::future::join_all;
use ottla_serde::registry::ProtoField;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::rbac::glob;
use crate::state::AppState;

/// `[odd]`: the platform's URL and a collector's token.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OddConfig {
    pub url: String,
    pub token: Option<String>,
    /// Topic name glob; internal topics and names starting with `_` are never exported.
    #[serde(default = "all")]
    pub topics: String,
    #[serde(default = "default_interval")]
    pub interval_secs: u64,
}

fn all() -> String {
    "*".into()
}

fn default_interval() -> u64 {
    300
}

/// What one `POST /ingestion/entities` carries.
pub struct Source {
    pub oddrn: String,
    pub name: String,
    pub entities: Vec<Value>,
}

pub fn cluster_oddrn(bootstrap: &str) -> String {
    let mut hosts: Vec<&str> = bootstrap.split(',').map(str::trim).collect();
    hosts.sort_unstable();
    format!("//kafka/cluster/{}", hosts.join(","))
}

fn connect_oddrn(url: &str) -> String {
    let host = url.split_once("://").map_or(url, |(_, rest)| rest).split('/').next().unwrap_or_default();
    format!("//kafkaconnect/host/{host}")
}

fn field(oddrn: String, name: &str, parent: Option<&str>, ty: &str, logical: &str, nullable: bool, key: bool) -> Value {
    let mut f = json!({ "oddrn": oddrn, "name": name, "type": { "type": ty, "logical_type": logical, "is_nullable": nullable }, "is_key": key, "is_value": !key });
    if let Some(p) = parent {
        f["parent_field_oddrn"] = json!(p);
    }
    f
}

/// An Avro type: its ODD type, its name, whether a union lets it be null, and the record to descend into.
fn avro(t: &Value) -> (&'static str, String, bool, Option<&Value>) {
    match t {
        Value::String(s) => (
            match s.as_str() {
                "string" => "TYPE_STRING",
                "int" | "long" => "TYPE_INTEGER",
                "float" | "double" => "TYPE_NUMBER",
                "boolean" => "TYPE_BOOLEAN",
                "bytes" => "TYPE_BINARY",
                _ => "TYPE_UNKNOWN",
            },
            s.clone(),
            s == "null",
            None,
        ),
        Value::Array(branches) => {
            let mut rest = branches.iter().filter(|b| b.as_str() != Some("null"));
            match (rest.next(), rest.next()) {
                (Some(only), None) => {
                    let (ty, name, _, record) = avro(only);
                    (ty, name, branches.len() > 1, record)
                }
                _ => ("TYPE_UNION", "union".into(), branches.len() > rest.count() + 2, None),
            }
        }
        Value::Object(o) => {
            let kind = o.get("type").and_then(Value::as_str).unwrap_or_default();
            let logical = o.get("logicalType").and_then(Value::as_str);
            let name = logical.or(o.get("name").and_then(Value::as_str)).unwrap_or(kind).to_string();
            match (kind, logical) {
                ("record", _) => ("TYPE_STRUCT", name, false, Some(t)),
                ("array", _) => ("TYPE_LIST", name, false, None),
                ("map", _) => ("TYPE_MAP", name, false, None),
                ("enum", _) => ("TYPE_STRING", name, false, None),
                ("fixed", None) => ("TYPE_BINARY", name, false, None),
                (_, Some(l)) if l.starts_with("timestamp") || l == "date" => ("TYPE_DATETIME", name, false, None),
                (_, Some(l)) if l.starts_with("time") => ("TYPE_TIME", name, false, None),
                (_, Some("decimal")) => ("TYPE_NUMBER", name, false, None),
                _ => (avro(&json!(kind)).0, name, false, None),
            }
        }
        _ => ("TYPE_UNKNOWN", "unknown".into(), false, None),
    }
}

/// How deep nested records and objects are followed; recursive schemas end here.
const DEPTH: usize = 8;

fn avro_fields(record: &Value, parent: &str, key: bool, depth: usize, out: &mut Vec<Value>) {
    for f in record.get("fields").and_then(Value::as_array).into_iter().flatten() {
        let Some(name) = f.get("name").and_then(Value::as_str) else { continue };
        let (ty, logical, nullable, nested) = avro(f.get("type").unwrap_or(&Value::Null));
        let oddrn = format!("{parent}/fields/{name}");
        out.push(field(oddrn.clone(), name, Some(parent), ty, &logical, nullable, key));
        if let (Some(nested), true) = (nested, depth < DEPTH) {
            avro_fields(nested, &oddrn, key, depth + 1, out);
        }
    }
}

fn json_fields(schema: &Value, parent: &str, key: bool, depth: usize, out: &mut Vec<Value>) {
    let required: Vec<&str> = schema.get("required").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
    for (name, p) in schema.get("properties").and_then(Value::as_object).into_iter().flatten() {
        let kind = match p.get("type") {
            Some(Value::String(s)) => s.as_str(),
            // ["string", "null"]
            Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).find(|s| *s != "null").unwrap_or("null"),
            _ => "",
        };
        let format = p.get("format").and_then(Value::as_str);
        let ty = match (kind, format) {
            ("string", Some("date-time" | "date")) => "TYPE_DATETIME",
            ("string", Some("time")) => "TYPE_TIME",
            ("string", _) => "TYPE_STRING",
            ("integer", _) => "TYPE_INTEGER",
            ("number", _) => "TYPE_NUMBER",
            ("boolean", _) => "TYPE_BOOLEAN",
            ("object", _) => "TYPE_STRUCT",
            ("array", _) => "TYPE_LIST",
            _ => "TYPE_UNKNOWN",
        };
        let oddrn = format!("{parent}/fields/{name}");
        out.push(field(oddrn.clone(), name, Some(parent), ty, format.unwrap_or(kind), !required.contains(&name.as_str()), key));
        if kind == "object" && depth < DEPTH {
            json_fields(p, &oddrn, key, depth + 1, out);
        }
    }
}

fn proto_fields(fields: &[ProtoField], parent: &str, key: bool, out: &mut Vec<Value>) {
    for f in fields {
        let ty = match (f.kind, f.type_name.as_str()) {
            ("struct", "google.protobuf.Timestamp") => "TYPE_DATETIME",
            ("struct", "google.protobuf.Duration") => "TYPE_DURATION",
            ("struct", _) => "TYPE_STRUCT",
            ("list", _) => "TYPE_LIST",
            ("map", _) => "TYPE_MAP",
            ("integer", _) => "TYPE_INTEGER",
            ("number", _) => "TYPE_NUMBER",
            ("boolean", _) => "TYPE_BOOLEAN",
            ("binary", _) => "TYPE_BINARY",
            // An enum travels as a number and reads as its name.
            ("string" | "enum", _) => "TYPE_STRING",
            _ => "TYPE_UNKNOWN",
        };
        let oddrn = format!("{parent}/fields/{}", f.name);
        out.push(field(oddrn.clone(), &f.name, Some(parent), ty, &f.type_name, f.optional, key));
        if matches!(ty, "TYPE_STRUCT" | "TYPE_LIST") {
            proto_fields(&f.fields, &oddrn, key, out);
        }
    }
}

/// The fields of a key or value schema: a root named `key` or `value`, and under it what the schema names.
/// Protobuf gets the root only here; its fields need the compiled schema (`proto_fields`).
pub fn fields(topic: &str, key: bool, schema_type: &str, schema: &str) -> Vec<Value> {
    let part = if key { "key" } else { "value" };
    let root = format!("{topic}/columns/{part}");
    let parsed: Value = serde_json::from_str(schema).unwrap_or(Value::Null);
    let mut out = vec![];
    match schema_type {
        "AVRO" => {
            let (ty, logical, nullable, record) = avro(&parsed);
            out.push(field(root.clone(), part, None, ty, &logical, nullable, key));
            if let Some(record) = record {
                avro_fields(record, &root, key, 1, &mut out);
            }
        }
        "JSON" => {
            out.push(field(root.clone(), part, None, "TYPE_STRUCT", "object", false, key));
            json_fields(&parsed, &root, key, 1, &mut out);
        }
        other => out.push(field(root, part, None, "TYPE_STRUCT", &other.to_lowercase(), false, key)),
    }
    out
}

const METADATA: &str = "https://raw.githubusercontent.com/opendatadiscovery/opendatadiscovery-specification/main/specification/extensions/kafka.json#/definitions/";

fn metadata(definition: &str, values: Value) -> Value {
    json!([{ "schema_url": format!("{METADATA}{definition}"), "metadata": values }])
}

/// A sink reads its topics and a source writes them.
pub fn connector(source: &str, cluster: &str, name: &str, v: &Value, active: &[String]) -> Value {
    let text = |p: &str| v.pointer(p).and_then(Value::as_str);
    let sink = text("/status/type").or(text("/info/type")) == Some("sink");
    let mut topics: Vec<String> = text("/info/config/topics").or(text("/info/config/topic")).into_iter().flat_map(|t| t.split(',')).map(|t| t.trim().to_string()).filter(|t| !t.is_empty()).collect();
    topics.extend(active.iter().cloned());
    topics.sort_unstable();
    topics.dedup();
    let topics: Vec<String> = topics.iter().map(|t| format!("{cluster}/topics/{t}")).collect();
    let (inputs, outputs) = if sink { (topics, vec![]) } else { (vec![], topics) };
    json!({
        "oddrn": format!("{source}/connectors/{name}"), "name": name, "type": "JOB",
        "metadata": metadata("KafkaConnectorExtension", json!({ "class": text("/info/config/connector.class"), "type": if sink { "sink" } else { "source" }, "state": text("/status/connector/state") })),
        "data_transformer": { "inputs": inputs, "outputs": outputs },
    })
}

/// Everything one cluster exports: its topics, then each Connect cluster's connectors.
pub async fn collect(s: &AppState, cluster: &str, pattern: &str) -> Result<Vec<Source>, String> {
    let cfg = s.configs().find(|c| c.name == cluster).ok_or("no such cluster")?;
    let backend = s.backend(cluster).await.map_err(|_| "cluster unavailable".to_string())?;
    let names: Vec<String> = backend.topic_names().await.map_err(|e| e.to_string())?.into_iter().filter(|n| glob(pattern, n)).collect();
    let topics = backend.topics(&names).await.map_err(|e| e.to_string())?;
    let root = cluster_oddrn(&cfg.bootstrap);
    let registry = s.registry(cluster).ok();
    let subjects = match &registry {
        Some(r) => r.client.subjects(None).await.unwrap_or_default(),
        None => vec![],
    };
    let entities = join_all(topics.iter().filter(|t| !t.internal && !t.name.starts_with('_')).map(async |t| {
        let oddrn = format!("{root}/topics/{}", t.name);
        let mut list = vec![];
        for key in [true, false] {
            let subject = format!("{}-{}", t.name, if key { "key" } else { "value" });
            let Some(r) = registry.as_ref().filter(|_| subjects.contains(&subject)) else { continue };
            if let Ok(v) = r.client.version(&subject, "latest").await {
                list.extend(fields(&oddrn, key, &v.schema_type, &v.schema));
                let compiled = if v.schema_type == "PROTOBUF" { r.parsed(v.id).await } else { None };
                if let Some(message) = compiled.and_then(|p| p.proto_fields(DEPTH)) {
                    proto_fields(&message, &format!("{oddrn}/columns/{}", if key { "key" } else { "value" }), key, &mut list);
                }
            }
        }
        let replicas = t.partitions.first().map_or(0, |p| p.replicas.len());
        json!({
            "oddrn": oddrn, "name": t.name, "type": "KAFKA_TOPIC",
            "metadata": metadata("KafkaTopicExtension", json!({ "partitions": t.partitions.len(), "replication_factor": replicas })),
            "dataset": { "field_list": list },
        })
    }))
    .await;
    let mut out = vec![Source { oddrn: root.clone(), name: format!("Kafka {cluster}"), entities }];
    for (connect, client) in s.connects(cluster).map_err(|_| "no such cluster")? {
        let url = cfg.connect.iter().find(|c| &c.name == connect).map_or("", |c| c.endpoint.url.as_str());
        let source = connect_oddrn(url);
        let Ok(Value::Object(map)) = client.connectors().await else { continue };
        let entities = join_all(map.iter().map(async |(name, v)| connector(&source, &root, name, v, &client.active_topics(name).await))).await;
        out.push(Source { oddrn: source, name: format!("Kafka Connect {connect} ({cluster})"), entities });
    }
    Ok(out)
}

async fn post(client: &reqwest::Client, cfg: &OddConfig, path: &str, body: &Value) -> Result<(), String> {
    let mut req = client.post(format!("{}{path}", cfg.url.trim_end_matches('/'))).json(body);
    if let Some(token) = &cfg.token {
        req = req.bearer_auth(token);
    }
    let res = req.send().await.map_err(|e| e.to_string())?;
    if res.status().is_success() {
        return Ok(());
    }
    Err(format!("{}: {}", res.status(), res.text().await.unwrap_or_default().chars().take(300).collect::<String>()))
}

/// One export of every cluster; returns how many entities went out.
pub async fn export(client: &reqwest::Client, s: &AppState, cfg: &OddConfig) -> Result<usize, String> {
    let names: Vec<String> = s.configs().map(|c| c.name.clone()).collect();
    let mut sent = 0;
    for name in names {
        let sources = match collect(s, &name, &cfg.topics).await {
            Ok(sources) => sources,
            Err(e) => {
                tracing::warn!("odd: {name}: {e}");
                continue;
            }
        };
        let list: Vec<Value> = sources.iter().map(|s| json!({ "oddrn": s.oddrn, "name": s.name })).collect();
        post(client, cfg, "/ingestion/datasources", &json!({ "items": list })).await?;
        for source in sources {
            sent += source.entities.len();
            post(client, cfg, "/ingestion/entities", &json!({ "data_source_oddrn": source.oddrn, "items": source.entities })).await?;
        }
    }
    Ok(sent)
}

pub fn spawn(shared: crate::state::Shared) {
    tokio::spawn(async move {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(60)).build().unwrap_or_default();
        loop {
            let state = shared.get();
            let Some(cfg) = state.odd.clone().filter(|c| c.interval_secs > 0) else {
                drop(state);
                tokio::time::sleep(crate::stats::IDLE).await;
                continue;
            };
            match export(&client, &state, &cfg).await {
                Ok(n) => tracing::debug!("odd: exported {n} entities"),
                Err(e) => tracing::warn!("odd: {}: {e}", cfg.url),
            }
            drop(state);
            tokio::time::sleep(Duration::from_secs(cfg.interval_secs)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(f: &Value) -> (String, String, bool) {
        (f["oddrn"].as_str().unwrap().rsplit_once("/columns/").unwrap().1.to_string(), f["type"]["type"].as_str().unwrap().to_string(), f["type"]["is_nullable"].as_bool().unwrap())
    }

    #[test]
    fn avro_records_become_nested_fields() {
        let schema = r#"{"type":"record","name":"Order","fields":[
            {"name":"id","type":"long"},
            {"name":"note","type":["null","string"]},
            {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
            {"name":"buyer","type":{"type":"record","name":"Buyer","fields":[{"name":"tags","type":{"type":"array","items":"string"}}]}}]}"#;
        let f = fields("//kafka/cluster/b/topics/orders", false, "AVRO", schema);
        let rows: Vec<_> = f.iter().map(row).collect();
        let want = [
            ("value", "TYPE_STRUCT", false),
            ("value/fields/id", "TYPE_INTEGER", false),
            ("value/fields/note", "TYPE_STRING", true),
            ("value/fields/at", "TYPE_DATETIME", false),
            ("value/fields/buyer", "TYPE_STRUCT", false),
            ("value/fields/buyer/fields/tags", "TYPE_LIST", false),
        ];
        assert_eq!(rows, want.map(|(a, b, c)| (a.to_string(), b.to_string(), c)));
        assert_eq!(f[5]["parent_field_oddrn"], "//kafka/cluster/b/topics/orders/columns/value/fields/buyer");
        assert_eq!((f[0]["is_value"].as_bool(), f[0].get("parent_field_oddrn")), (Some(true), None));
    }

    #[test]
    fn json_schema_properties_and_bare_types() {
        let schema = r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"when":{"type":["string","null"],"format":"date-time"},"in":{"type":"object","properties":{"x":{"type":"number"}}}}}"#;
        let rows: Vec<_> = fields("t", true, "JSON", schema).iter().map(row).collect();
        let want = [
            ("key", "TYPE_STRUCT", false),
            ("key/fields/id", "TYPE_INTEGER", false),
            ("key/fields/when", "TYPE_DATETIME", true),
            ("key/fields/in", "TYPE_STRUCT", true),
            ("key/fields/in/fields/x", "TYPE_NUMBER", true),
        ];
        assert_eq!(rows, want.map(|(a, b, c)| (a.to_string(), b.to_string(), c)));
        assert_eq!(fields("t", true, "AVRO", r#""string""#).iter().map(row).collect::<Vec<_>>(), [("key".to_string(), "TYPE_STRING".to_string(), false)]);
        assert_eq!(fields("t", false, "PROTOBUF", "syntax = \"proto3\";").len(), 1);
    }

    #[test]
    fn protobuf_messages_become_nested_fields() {
        let schema = "syntax = \"proto3\"; import \"google/protobuf/timestamp.proto\"; message Order { string id = 1; google.protobuf.Timestamp at = 2; repeated Item items = 3; message Item { optional int32 qty = 1; } }";
        let message = ottla_serde::registry::Parsed::new("PROTOBUF", schema, vec![]).unwrap().proto_fields(DEPTH).unwrap();
        let mut f = fields("t", false, "PROTOBUF", schema);
        proto_fields(&message, "t/columns/value", false, &mut f);
        let rows: Vec<_> = f.iter().map(row).collect();
        let want = [
            ("value", "TYPE_STRUCT", false),
            ("value/fields/id", "TYPE_STRING", false),
            ("value/fields/at", "TYPE_DATETIME", true),
            ("value/fields/items", "TYPE_LIST", false),
            ("value/fields/items/fields/qty", "TYPE_INTEGER", true),
        ];
        assert_eq!(rows, want.map(|(a, b, c)| (a.to_string(), b.to_string(), c)));
        assert_eq!(f[4]["type"]["logical_type"], "int32");
    }

    #[test]
    fn a_recursive_avro_schema_ends() {
        // A named reference is a string, so recursion by name never descends.
        let schema = r#"{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}"#;
        assert_eq!(fields("t", false, "AVRO", schema).len(), 2);
    }

    #[test]
    fn connectors_point_at_their_topics() {
        let c = "//kafka/cluster/b:9092";
        let sink = json!({ "info": { "config": { "connector.class": "S3Sink", "topics": "a, b" } }, "status": { "type": "sink", "connector": { "state": "RUNNING" } } });
        let e = connector("//kafkaconnect/host/c:8083", c, "s3", &sink, &["b".into()]);
        assert_eq!(e["oddrn"], "//kafkaconnect/host/c:8083/connectors/s3");
        assert_eq!(e["data_transformer"], json!({ "inputs": [format!("{c}/topics/a"), format!("{c}/topics/b")], "outputs": [] }));
        let source = json!({ "status": { "type": "source" } });
        assert_eq!(connector("x", c, "pg", &source, &["out".into()])["data_transformer"]["outputs"], json!([format!("{c}/topics/out")]));
    }

    #[test]
    fn oddrns() {
        assert_eq!(cluster_oddrn("b2:9092, b1:9092"), "//kafka/cluster/b1:9092,b2:9092");
        assert_eq!(connect_oddrn("http://connect:8083/"), "//kafkaconnect/host/connect:8083");
    }
}
