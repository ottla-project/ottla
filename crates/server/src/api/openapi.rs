//! The API described as OpenAPI 3.1, from the same types the handlers use.
//!
//! `OPS` lists every route; a test holds it against the router. `ottla openapi` prints the
//! document, and the web client in `web/src/client` is generated from it (`pnpm gen:api`, Hey API).

use std::collections::{BTreeMap, HashMap};

use axum::Json;
use ottla_integr::schema_registry::{Compatibility, NewSchema, SchemaVersion};
use ottla_kafka::admin::{Acl, ActiveProducer, ConfigEntry, Feature, GroupLag, LogDir, Move, NewTopic, Quorum, Quota, QuotaChange, Reassignment, ScramUser, Transaction, TransactionDetail};
use ottla_kafka::model::*;
use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde_json::{Map, Value, json};

use super::{ClusterRef, FilterText, HistoryReply, ListQuery, MessagesQuery, Overview, Page, SerdeQuery, SeriesReply, Verdict};
use super::{admin, analysis, cluster, connect, cruise, ksql, multi, ops, produce, schemas, search, settings, sql};

/// Takes the generator for responses or the one for requests: an optional field is always
/// present in what the server writes, and may be left out of what it reads.
type Gen = fn(&mut SchemaGenerator) -> Value;

/// A reference to the type's schema, which lands under `components`.
fn of<T: JsonSchema>(g: &mut SchemaGenerator) -> Value {
    g.subschema_for::<T>().to_value()
}

/// The type's schema with nothing referenced, for query structs whose fields become parameters.
fn inline<T: JsonSchema>(_: &mut SchemaGenerator) -> Value {
    SchemaSettings::draft2020_12().with(|s| s.inline_subschemas = true).into_generator().into_root_schema_for::<T>().to_value()
}

/// The parameters of two query structs as one.
fn merged<A: JsonSchema, B: JsonSchema>(g: &mut SchemaGenerator) -> Value {
    let (mut q, more) = (inline::<A>(g), inline::<B>(g));
    for key in ["properties", "required"] {
        match (&mut q[key], &more[key]) {
            (Value::Object(into), Value::Object(from)) => into.extend(from.clone()),
            (Value::Array(into), Value::Array(from)) => into.extend(from.clone()),
            (slot, from) if slot.is_null() => *slot = from.clone(),
            _ => {}
        }
    }
    q
}

struct Op {
    /// The operationId, and the name of the generated client function.
    id: &'static str,
    method: &'static str,
    path: &'static str,
    tag: &'static str,
    summary: &'static str,
    query: Option<Gen>,
    body: Option<Gen>,
    ok: Option<Gen>,
    /// The success body's media type when it is not JSON.
    media: Option<&'static str>,
}

const fn op(id: &'static str, method: &'static str, path: &'static str, tag: &'static str, summary: &'static str) -> Op {
    Op { id, method, path, tag, summary, query: None, body: None, ok: None, media: None }
}

impl Op {
    const fn query(self, g: Gen) -> Self {
        Op { query: Some(g), ..self }
    }

    const fn body(self, g: Gen) -> Self {
        Op { body: Some(g), ..self }
    }

    const fn ok(self, g: Gen) -> Self {
        Op { ok: Some(g), ..self }
    }

    const fn media(self, m: &'static str) -> Self {
        Op { media: Some(m), ..self }
    }
}

type Changes = BTreeMap<String, Option<String>>;

const OPS: &[Op] = &[
    op("login", "post", "/auth/login", "Auth", "Sign in with a username and password; sets the session cookie").body(of::<crate::auth::Login>).ok(of::<crate::auth::Me>),
    op("logout", "post", "/auth/logout", "Auth", "End the session"),
    op("getMe", "get", "/auth/me", "Auth", "Who is signed in, and whether sign-in is required").ok(of::<crate::auth::Me>),
    op("oidcLogin", "get", "/auth/oidc/login", "Auth", "Redirect to the identity provider"),
    op("oidcCallback", "get", "/auth/oidc/callback", "Auth", "Where the identity provider sends the browser back"),
    op("getSettings", "get", "/settings", "Settings", "The configuration in effect, without secrets").ok(of::<settings::Settings>),
    op("getConfigFile", "get", "/settings/config", "Settings", "The configuration file as text; needs dynamic_config").ok(of::<settings::ConfigFile>),
    op("putConfigFile", "put", "/settings/config", "Settings", "Replace the configuration file and put it in effect").body(of::<settings::ConfigText>).ok(of::<settings::Applied>),
    op("uploadFile", "post", "/settings/files", "Settings", "Store a PEM certificate or key next to the configuration file").body(of::<settings::Upload>).ok(of::<settings::Uploaded>),
    op("checkConfig", "post", "/settings/config/check", "Settings", "Parse a configuration and try to reach its clusters").body(of::<settings::ConfigText>).ok(of::<settings::ConfigCheck>),
    op("listClusters", "get", "/clusters", "Clusters", "The clusters the caller may see").ok(of::<Vec<ClusterRef>>),
    op("getOverview", "get", "/clusters/{c}", "Clusters", "Brokers, controller and counts").ok(of::<Overview>),
    op("getClusterHistory", "get", "/clusters/{c}/history", "Clusters", "Cluster totals over time, from the stats scheduler").ok(of::<HistoryReply>),
    op("getBrokerMetrics", "get", "/clusters/{c}/broker-metrics", "Brokers", "What each broker's metrics endpoint answered last").ok(of::<Vec<crate::scrape::BrokerSummary>>),
    op("search", "get", "/clusters/{c}/search", "Clusters", "Topics, groups, schemas and connectors by name").query(inline::<search::Params>).ok(of::<search::Hits>),
    op("searchMessages", "get", "/clusters/{c}/search/messages", "Messages", "Records whose text has every word, from the message index")
        .query(inline::<search::MessageParams>)
        .ok(of::<Vec<crate::msgindex::Hit>>),
    op("listTopics", "get", "/clusters/{c}/topics", "Topics", "A page of topics").query(merged::<ListQuery, super::Labelled>).ok(of::<Page<TopicSummary>>),
    op("createTopic", "post", "/clusters/{c}/topics", "Topics", "Create a topic").body(of::<NewTopic>),
    op("getTopic", "get", "/clusters/{c}/topics/{name}", "Topics", "A topic's partitions").ok(of::<Topic>),
    op("deleteTopic", "delete", "/clusters/{c}/topics/{name}", "Topics", "Delete a topic"),
    op("addPartitions", "post", "/clusters/{c}/topics/{name}/partitions", "Topics", "Raise the partition count").body(of::<admin::Partitions>),
    op("electLeader", "post", "/clusters/{c}/topics/{name}/partitions/{partition}/elect", "Topics", "Elect the preferred leader"),
    op("getTopicConfig", "get", "/clusters/{c}/topics/{name}/config", "Topics", "A topic's configuration").ok(of::<Vec<ConfigEntry>>),
    op("patchTopicConfig", "patch", "/clusters/{c}/topics/{name}/config", "Topics", "Set configuration values; null resets one").body(of::<Changes>),
    op("getTopicGroups", "get", "/clusters/{c}/topics/{name}/groups", "Topics", "The groups that read a topic").ok(of::<Vec<admin::TopicGroup>>),
    op("analyzeTopic", "get", "/clusters/{c}/topics/{name}/analysis", "Topics", "Statistics over a sample of the newest records").query(inline::<analysis::Params>).ok(of::<analysis::Analysis>),
    op("streamMessages", "get", "/clusters/{c}/topics/{name}/messages", "Messages", "Records as server-sent events: message, progress, done, error")
        .query(inline::<MessagesQuery>)
        .ok(of::<Message>)
        .media("text/event-stream"),
    op("produce", "post", "/clusters/{c}/topics/{name}/messages", "Messages", "Produce one record").body(of::<produce::Body>).ok(of::<Produced>),
    op("purgeMessages", "delete", "/clusters/{c}/topics/{name}/messages", "Messages", "Delete records up to an offset, or all of them").body(of::<admin::Purge>),
    op("streamMultiMessages", "get", "/clusters/{c}/messages", "Messages", "Records of several topics as server-sent events, each with its topic; ends with an end event")
        .query(merged::<MessagesQuery, multi::Topics>)
        .ok(of::<Message>)
        .media("text/event-stream"),
    op("copyMessages", "post", "/clusters/{c}/topics/{name}/copy", "Messages", "Copy records to another topic, of this or another cluster").body(of::<multi::CopyRequest>).ok(of::<multi::Copied>),
    op("checkFilter", "post", "/filter/check", "Messages", "Whether a message filter compiles").body(of::<FilterText>).ok(of::<Verdict>),
    op("exportMessages", "get", "/clusters/{c}/topics/{name}/messages/export", "Messages", "The same read as CSV, untruncated").query(inline::<MessagesQuery>).ok(of::<String>).media("text/csv"),
    op("getMessage", "get", "/clusters/{c}/topics/{name}/messages/{partition}/{offset}", "Messages", "One record, whole").query(inline::<SerdeQuery>).ok(of::<Message>),
    op("listGroups", "get", "/clusters/{c}/groups", "Groups", "Consumer, share and streams groups").ok(of::<Vec<Group>>),
    op("getTopicHistory", "get", "/clusters/{c}/topics/{name}/history", "Topics", "The topic's summed end offsets over time, from the stats scheduler").ok(of::<SeriesReply>),
    op("getGroupHistory", "get", "/clusters/{c}/groups/{id}/history", "Groups", "The group's lag over time, from the stats scheduler").ok(of::<SeriesReply>),
    op("getGroupLags", "get", "/clusters/{c}/group-lags", "Groups", "Lag per group and topic").ok(of::<HashMap<String, GroupLag>>),
    op("getGroup", "get", "/clusters/{c}/groups/{id}", "Groups", "Members, offsets and lag").ok(of::<GroupDetail>),
    op("deleteGroup", "delete", "/clusters/{c}/groups/{id}", "Groups", "Delete a group"),
    op("resetOffsets", "post", "/clusters/{c}/groups/{id}/offsets", "Groups", "Reset offsets, or with dryRun only preview; answers the new offset per partition")
        .body(of::<admin::Reset>)
        .ok(of::<BTreeMap<i32, i64>>),
    op("deleteOffsets", "delete", "/clusters/{c}/groups/{id}/offsets", "Groups", "Delete a group's offsets for a topic").query(inline::<admin::OfTopic>),
    op("getCruiseState", "get", "/clusters/{c}/cruise-control/state", "Clusters", "What Cruise Control is doing").ok(of::<serde_json::Value>),
    op("getCruiseTasks", "get", "/clusters/{c}/cruise-control/tasks", "Clusters", "Recent requests to Cruise Control").ok(of::<serde_json::Value>),
    op("rebalance", "post", "/clusters/{c}/cruise-control/rebalance", "Clusters", "The moves that would balance the cluster; makes them unless dryRun")
        .body(of::<cruise::Rebalance>)
        .ok(of::<serde_json::Value>),
    op("stopCruise", "post", "/clusters/{c}/cruise-control/stop", "Clusters", "Stop the rebalance in progress").ok(of::<serde_json::Value>),
    op("listClientMetrics", "get", "/clusters/{c}/client-metrics", "Clusters", "Names of the client-metrics subscriptions (KIP-714)").ok(of::<Vec<String>>),
    op("getClientMetricsConfig", "get", "/clusters/{c}/client-metrics/{name}/config", "Clusters", "A client-metrics subscription's configuration").ok(of::<Vec<ConfigEntry>>),
    op("patchClientMetricsConfig", "patch", "/clusters/{c}/client-metrics/{name}/config", "Clusters", "Set a subscription's values; null resets one, and one with none left is gone")
        .body(of::<Changes>),
    op("getGroupConfig", "get", "/clusters/{c}/groups/{id}/config", "Groups", "A group's configuration").ok(of::<Vec<ConfigEntry>>),
    op("patchGroupConfig", "patch", "/clusters/{c}/groups/{id}/config", "Groups", "Set configuration values; null resets one").body(of::<Changes>),
    op("getBrokerConfig", "get", "/clusters/{c}/brokers/{id}/config", "Brokers", "A broker's configuration").ok(of::<Vec<ConfigEntry>>),
    op("patchBrokerConfig", "patch", "/clusters/{c}/brokers/{id}/config", "Brokers", "Set configuration values; null resets one").body(of::<Changes>),
    op("listLogDirs", "get", "/clusters/{c}/log-dirs", "Brokers", "Log directories and the replicas in them").ok(of::<Vec<LogDir>>),
    op("listReassignments", "get", "/clusters/{c}/reassignments", "Brokers", "Partition reassignments in progress").ok(of::<Vec<Reassignment>>),
    op("reassign", "post", "/clusters/{c}/reassignments", "Brokers", "Start or cancel a reassignment").body(of::<admin::Reassign>),
    op("reassignMany", "put", "/clusters/{c}/reassignments", "Brokers", "Start several reassignments at once").body(of::<Vec<Move>>),
    op("planReassignment", "post", "/clusters/{c}/reassignment-plan", "Brokers", "Propose where the partitions of some topics should be")
        .body(of::<cluster::PlanRequest>)
        .ok(of::<Vec<cluster::PlannedMove>>),
    op("moveReplica", "post", "/clusters/{c}/log-dirs", "Brokers", "Move a replica to another log directory of its broker").body(of::<cluster::ReplicaMove>),
    op("getBrokerLoad", "get", "/clusters/{c}/broker-load", "Brokers", "Replicas and leaders per broker, and how far each is from an even share").ok(of::<Vec<cluster::BrokerLoad>>),
    op("getQuorum", "get", "/clusters/{c}/quorum", "Brokers", "The KRaft metadata quorum").ok(of::<Quorum>),
    op("listFeatures", "get", "/clusters/{c}/features", "Brokers", "Supported and finalized feature levels").ok(of::<Vec<Feature>>),
    op("getTopicSizes", "get", "/clusters/{c}/topic-sizes", "Topics", "Bytes on disk per topic, over every replica").ok(of::<HashMap<String, i64>>),
    op("getTopicProducers", "get", "/clusters/{c}/topics/{name}/producers", "Topics", "The producers each partition leader remembers").ok(of::<Vec<ActiveProducer>>),
    op("getTopicConnectors", "get", "/clusters/{c}/topics/{name}/connectors", "Topics", "The connectors that read or write a topic").ok(of::<Vec<connect::TopicConnector>>),
    op("recreateTopic", "post", "/clusters/{c}/topics/{name}/recreate", "Topics", "Delete a topic and create it again with the same settings"),
    op("listAcls", "get", "/clusters/{c}/acls", "Security", "ACL bindings").ok(of::<Vec<Acl>>),
    op("createAcl", "post", "/clusters/{c}/acls", "Security", "Create an ACL binding").body(of::<Acl>),
    op("deleteAcl", "delete", "/clusters/{c}/acls", "Security", "Delete an ACL binding").body(of::<Acl>),
    op("listScramUsers", "get", "/clusters/{c}/scram", "Security", "SCRAM users").ok(of::<Vec<ScramUser>>),
    op("putScramUser", "put", "/clusters/{c}/scram/{user}", "Security", "Create a SCRAM credential or change its password").body(of::<admin::ScramUpsert>),
    op("deleteScramUser", "delete", "/clusters/{c}/scram/{user}", "Security", "Delete a SCRAM credential").query(inline::<admin::Mechanism>),
    op("listQuotas", "get", "/clusters/{c}/quotas", "Security", "Client quotas").ok(of::<Vec<Quota>>),
    op("setQuota", "post", "/clusters/{c}/quotas", "Security", "Set or remove a client quota").body(of::<QuotaChange>),
    op("listTransactions", "get", "/clusters/{c}/transactions", "Transactions", "Transactional ids and their state").ok(of::<Vec<Transaction>>),
    op("getTransaction", "get", "/clusters/{c}/transactions/{id}", "Transactions", "One transaction: producer, timeout, partitions").ok(of::<TransactionDetail>),
    op("listSchemas", "get", "/clusters/{c}/schemas", "Schemas", "A page of subjects, each at its latest version").query(merged::<ListQuery, schemas::InContext>).ok(of::<Page<SchemaVersion>>),
    op("listAudit", "get", "/audit", "Server", "The newest audit records this server remembers").query(inline::<ops::AuditQuery>).ok(of::<Vec<crate::audit::Entry>>),
    op("listAlerts", "get", "/alerts", "Server", "Alert rules and what each has firing").ok(of::<Vec<crate::alerts::RuleState>>),
    op("getHealth", "get", "/clusters/{c}/health", "Clusters", "What looks wrong or risky in the cluster's topics").ok(of::<ops::Health>),
    op("getGraphs", "get", "/clusters/{c}/graphs", "Clusters", "The configured PromQL graphs, read from the cluster's Prometheus").query(inline::<ops::Range>).ok(of::<Vec<ops::Graph>>),
    op("getCatalog", "get", "/clusters/{c}/catalog", "Topics", "Who owns which topics, as the configuration has it").ok(of::<Vec<ops::CatalogEntry>>),
    op("getTopicMeta", "get", "/clusters/{c}/topics/{name}/meta", "Topics", "What the catalog says about a topic, with its Markdown document").ok(of::<ops::TopicMeta>),
    op("queryTopic", "post", "/clusters/{c}/topics/{name}/sql", "Messages", "Run one SELECT over a bounded read of the topic")
        .query(inline::<MessagesQuery>)
        .body(of::<sql::Body>)
        .ok(of::<sql::Reply>),
    op("listSchemaContexts", "get", "/clusters/{c}/schema-contexts", "Schemas", "Context names; . is the default").ok(of::<Vec<String>>),
    op("syncAcls", "post", "/clusters/{c}/acl-sync", "Security", "Create the listed ACL bindings that are missing, and optionally delete the rest").body(of::<admin::AclSync>).ok(of::<admin::AclPlan>),
    op("getKsqlObjects", "get", "/clusters/{c}/ksql/objects", "ksqlDB", "Streams, tables and running queries").ok(of::<ksql::Objects>),
    op("getPluginConfig", "get", "/clusters/{c}/connect/{connect}/plugins/{class}/config", "Connect", "The settings a connector plugin defines").ok(of::<Vec<connect::Setting>>),
    op("getConnectorOffsets", "get", "/clusters/{c}/connect/{connect}/connectors/{name}/offsets", "Connect", "A connector's offsets").ok(of::<connect::doc::Offsets>),
    op("resetConnectorOffsets", "delete", "/clusters/{c}/connect/{connect}/connectors/{name}/offsets", "Connect", "Reset a stopped connector's offsets"),
    op("getSubject", "get", "/clusters/{c}/schemas/{subject}", "Schemas", "A subject's versions and compatibility").ok(of::<schemas::Detail>),
    op("registerSchema", "post", "/clusters/{c}/schemas/{subject}", "Schemas", "Register a version").body(of::<NewSchema>).ok(of::<schemas::Registered>),
    op("deleteSubject", "delete", "/clusters/{c}/schemas/{subject}", "Schemas", "Delete a subject").query(inline::<schemas::Delete>),
    op("checkSchema", "post", "/clusters/{c}/schemas/{subject}/check", "Schemas", "Check a schema against the subject's compatibility level").body(of::<NewSchema>).ok(of::<Compatibility>),
    op("setSubjectCompatibility", "put", "/clusters/{c}/schemas/{subject}/compatibility", "Schemas", "Set a subject's compatibility level").body(of::<schemas::Level>),
    op("deleteSchemaVersion", "delete", "/clusters/{c}/schemas/{subject}/versions/{version}", "Schemas", "Delete one version"),
    op("getDefaultCompatibility", "get", "/clusters/{c}/schema-compatibility", "Schemas", "The registry's default compatibility level").ok(of::<String>),
    op("parseSchema", "post", "/clusters/{c}/schema-parse", "Schemas", "Whether the server's parser takes a schema").body(of::<NewSchema>).ok(of::<Verdict>),
    op("setDefaultCompatibility", "put", "/clusters/{c}/schema-compatibility", "Schemas", "Set the registry's default compatibility level").body(of::<schemas::Level>),
    op("listConnectors", "get", "/clusters/{c}/connect", "Connect", "Connectors of every Connect cluster").ok(of::<connect::Listing>),
    op("listConnectClusters", "get", "/clusters/{c}/connect-clusters", "Connect", "Names of the configured Connect clusters").ok(of::<Vec<String>>),
    op("listPlugins", "get", "/clusters/{c}/connect/{connect}/plugins", "Connect", "Installed connector plugins").ok(of::<Vec<connect::doc::Plugin>>),
    op("validateConnector", "post", "/clusters/{c}/connect/{connect}/validate", "Connect", "The settings of a connector config the worker objects to")
        .body(of::<BTreeMap<String, String>>)
        .ok(of::<Vec<connect::Problem>>),
    op("createConnector", "post", "/clusters/{c}/connect/{connect}/connectors", "Connect", "Create a connector").body(of::<connect::Create>),
    op("getConnector", "get", "/clusters/{c}/connect/{connect}/connectors/{name}", "Connect", "A connector's config, status and tasks").ok(of::<connect::doc::Detail>),
    op("deleteConnector", "delete", "/clusters/{c}/connect/{connect}/connectors/{name}", "Connect", "Delete a connector"),
    op("putConnectorConfig", "put", "/clusters/{c}/connect/{connect}/connectors/{name}/config", "Connect", "Replace a connector's config; a masked value keeps what is stored")
        .body(of::<BTreeMap<String, String>>),
    op("restartTask", "post", "/clusters/{c}/connect/{connect}/connectors/{name}/tasks/{task}/restart", "Connect", "Restart one task"),
    op("connectorAction", "post", "/clusters/{c}/connect/{connect}/connectors/{name}/{action}", "Connect", "pause, resume, stop, restart or restart-failed (only the failed connector and tasks)"),
    op("getKsqlInfo", "get", "/clusters/{c}/ksql", "ksqlDB", "Server info").ok(of::<ksql::Info>),
    op("runKsql", "post", "/clusters/{c}/ksql", "ksqlDB", "Run a statement or a query").body(of::<ksql::Body>).ok(of::<ksql::Reply>),
];

const INTEGERS: [&str; 4] = ["partition", "offset", "version", "task"];

/// Points references at `<name>Input` for the names in `renamed`.
fn retarget(v: &mut Value, renamed: &[String]) {
    match v {
        Value::String(s) => {
            if s.strip_prefix("#/components/schemas/").is_some_and(|n| renamed.iter().any(|r| r == n)) {
                s.push_str("Input");
            }
        }
        Value::Array(l) => l.iter_mut().for_each(|v| retarget(v, renamed)),
        Value::Object(m) => m.values_mut().for_each(|v| retarget(v, renamed)),
        _ => {}
    }
}

fn parameters(o: &Op, g: &mut SchemaGenerator) -> Vec<Value> {
    let in_path = o.path.split('/').filter_map(|s| s.strip_prefix('{')?.strip_suffix('}')).map(|name| {
        let integer = INTEGERS.contains(&name) || (name == "id" && o.path.contains("/brokers/"));
        json!({ "name": name, "in": "path", "required": true, "schema": { "type": if integer { "integer" } else { "string" } } })
    });
    let query = o.query.map(|q| q(g)).unwrap_or_default();
    let required: Vec<&str> = query["required"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let in_query = query["properties"].as_object().into_iter().flatten().map(|(name, schema)| {
        let mut schema = schema.clone();
        let description = schema.as_object_mut().and_then(|s| s.remove("description"));
        let mut p = json!({ "name": name, "in": "query", "required": required.contains(&name.as_str()), "schema": schema });
        if let Some(d) = description {
            p["description"] = d;
        }
        p
    });
    in_path.chain(in_query).collect()
}

/// A property of any value is `true` to schemars and `{}` here: the same schema, but client generators drop `true` properties.
fn any_properties(v: &mut Value) {
    match v {
        Value::Object(m) => {
            if let Some(Value::Object(props)) = m.get_mut("properties") {
                props.values_mut().filter(|p| **p == Value::Bool(true)).for_each(|p| *p = json!({}));
            }
            m.values_mut().for_each(any_properties);
        }
        Value::Array(l) => l.iter_mut().for_each(any_properties),
        _ => {}
    }
}

/// Component names may not hold what Rust's generic names do.
fn clean_names(v: &mut Value) {
    match v {
        Value::String(s) if s.starts_with("#/components/schemas/") => *s = s.replace(['<', '>', ' ', ','], "_").trim_end_matches('_').to_string(),
        Value::Array(l) => l.iter_mut().for_each(clean_names),
        Value::Object(m) => m.values_mut().for_each(clean_names),
        _ => {}
    }
}

pub fn document() -> Value {
    let settings = || SchemaSettings::draft2020_12().with(|s| s.definitions_path = "/components/schemas".into());
    let (mut g, mut requests) = (settings().for_serialize().into_generator(), settings().into_generator());
    let mut bodies = Map::new();
    let error =
        json!({ "description": "The reason, as text", "content": { "application/json": { "schema": { "type": "object", "required": ["error"], "properties": { "error": { "type": "string" } } } } } });
    let mut paths = Map::new();
    for o in OPS {
        let mut operation = json!({ "operationId": o.id, "tags": [o.tag], "summary": o.summary, "parameters": parameters(o, &mut requests), "responses": { "default": error } });
        if let Some(body) = o.body {
            bodies.insert(format!("{} {}", o.method, o.path), body(&mut requests));
        }
        operation["responses"]["200"] = match o.ok {
            Some(ok) => json!({ "description": "OK", "content": { o.media.unwrap_or("application/json"): { "schema": ok(&mut g) } } }),
            None => json!({ "description": "Done" }),
        };
        paths.entry(o.path).or_insert_with(|| json!({}))[o.method] = operation;
    }
    // A type that is both read and written, and differs between the two, is `<name>Input` when read.
    let mut schemas: Map<String, Value> = g.take_definitions(true);
    let mut inputs: Value = requests.take_definitions(true).into();
    let renamed: Vec<String> = inputs.as_object().into_iter().flatten().filter(|(k, v)| schemas.get(*k).is_some_and(|s| s != *v)).map(|(k, _)| k.clone()).collect();
    retarget(&mut inputs, &renamed);
    for (name, schema) in inputs.as_object().cloned().unwrap_or_default() {
        schemas.insert(if renamed.contains(&name) { name + "Input" } else { name }, schema);
    }
    for (at, mut body) in bodies {
        retarget(&mut body, &renamed);
        let (method, path) = at.split_once(' ').unwrap_or_default();
        paths[path][method]["requestBody"] = json!({ "required": true, "content": { "application/json": { "schema": body } } });
    }
    schemas.sort_keys();
    let mut doc = json!({
        "openapi": "3.1.0",
        "info": { "title": "ottla", "version": env!("CARGO_PKG_VERSION"), "description": "A web UI for Apache Kafka. Every path is under /api." },
        "servers": [{ "url": "/api" }],
        "security": [{ "token": [] }, { "session": [] }],
        "paths": paths,
        "components": {
            "schemas": schemas,
            "securitySchemes": { "token": { "type": "http", "scheme": "bearer" }, "session": { "type": "apiKey", "in": "cookie", "name": "ottla_session" } },
        },
    });
    clean_names(&mut doc);
    any_properties(&mut doc);
    doc
}

pub async fn get() -> Json<Value> {
    Json(document())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// (method, path) of every `.route(...)` in the router's source.
    fn routed() -> BTreeSet<(String, String)> {
        let mut out = BTreeSet::new();
        for line in include_str!("../api.rs").lines().filter_map(|l| l.trim().strip_prefix(".route(\"")) {
            let (path, handlers) = line.split_once('"').unwrap();
            for method in ["get", "post", "put", "patch", "delete"] {
                let call = format!("{method}(");
                if handlers.match_indices(&call).any(|(i, _)| !handlers[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_')) {
                    out.insert((method.to_string(), path.to_string()));
                }
            }
        }
        out
    }

    /// Regenerate with `cargo run -- openapi > openapi.json`, then `pnpm gen:api` in web/.
    #[test]
    fn the_committed_document_is_current() {
        let committed: Value = serde_json::from_str(include_str!("../../../../openapi.json")).unwrap();
        assert!(committed == document(), "openapi.json is stale");
    }

    #[test]
    fn describes_every_route_and_nothing_else() {
        let described: BTreeSet<(String, String)> = OPS.iter().map(|o| (o.method.to_string(), o.path.to_string())).collect();
        let mut routed = routed();
        assert!(routed.remove(&("get".to_string(), "/openapi.json".to_string())));
        assert_eq!(described, routed);
        let ids: BTreeSet<&str> = OPS.iter().map(|o| o.id).collect();
        assert_eq!(ids.len(), OPS.len(), "operation ids repeat");
    }

    #[test]
    fn references_resolve_and_parameters_come_from_the_query_types() {
        let doc = document();
        fn refs(v: &Value, out: &mut Vec<String>) {
            match v {
                Value::Object(m) => m.iter().for_each(|(k, v)| match v.as_str() {
                    Some(s) if k == "$ref" => out.push(s.to_string()),
                    _ => refs(v, out),
                }),
                Value::Array(l) => l.iter().for_each(|v| refs(v, out)),
                _ => {}
            }
        }
        let mut all = vec![];
        refs(&doc, &mut all);
        assert!(all.len() > 50);
        for r in all {
            let name = r.strip_prefix("#/components/schemas/").unwrap_or_else(|| panic!("{r}"));
            assert!(name.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)), "{name}");
            assert!(doc["components"]["schemas"][name].is_object(), "{name}");
        }
        let params = doc["paths"]["/clusters/{c}/topics/{name}/messages"]["get"]["parameters"].as_array().unwrap();
        let names: Vec<&str> = params.iter().map(|p| p["name"].as_str().unwrap()).collect();
        assert!(names.starts_with(&["c", "name"]) && names.contains(&"keySerde") && names.contains(&"toOffset"), "{names:?}");
        assert_eq!(doc["paths"]["/clusters/{c}/brokers/{id}/config"]["get"]["parameters"][1]["schema"]["type"], "integer");
    }
}
