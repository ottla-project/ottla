use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use ottla_kafka::model::*;
use ottla_serde::{Part, Serde as Format};
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};

use crate::auth::{self, Access};
use crate::error::ApiError;
use crate::filter::Filter;
use crate::masking::{Mask, Masks};
use crate::rbac::{Action, Resource};
use crate::state::AppState;

pub(crate) mod admin;
mod analysis;
pub(crate) mod assistant;
pub(crate) mod cluster;
mod connect;
mod cruise;
mod export;
mod ksql;
mod multi;
pub(crate) mod openapi;
mod ops;
pub(crate) mod produce;
pub(crate) mod requests;
pub(crate) mod schemas;
mod search;
pub(crate) mod settings;
pub(crate) mod sql;

type S = State<Arc<AppState>>;
type R<T> = Result<Json<T>, ApiError>;

/// Every handler below takes [`Access`], which rejects unauthenticated callers.
pub fn router() -> Router<crate::state::Shared> {
    Router::new()
        .route("/auth/login", post(auth::login))
        .route("/auth/logout", post(auth::logout))
        .route("/auth/me", get(auth::me))
        .route("/auth/oidc/login", get(crate::oidc::login))
        .route("/auth/oidc/callback", get(crate::oidc::callback))
        .route("/auth/saml/login", get(crate::saml::login))
        .route("/auth/saml/acs", post(crate::saml::acs))
        .route("/auth/saml/metadata", get(crate::saml::metadata))
        .route("/clusters", get(clusters))
        .route("/clusters/{c}", get(overview))
        .route("/clusters/{c}/topics", get(topics).post(admin::create_topic))
        .route("/clusters/{c}/topics/{name}", get(topic).delete(admin::delete_topic))
        .route("/clusters/{c}/topics/{name}/partitions", post(admin::add_partitions))
        .route("/clusters/{c}/topics/{name}/partitions/{partition}/elect", post(admin::elect_leader))
        .route("/clusters/{c}/topics/{name}/config", get(admin::topic_config).patch(admin::alter_topic_config))
        .route("/clusters/{c}/topics/{name}/groups", get(admin::topic_groups))
        .route("/clusters/{c}/topics/{name}/producers", get(cluster::producers))
        .route("/clusters/{c}/topics/{name}/connectors", get(connect::for_topic))
        .route("/clusters/{c}/topics/{name}/recreate", post(cluster::recreate))
        .route("/clusters/{c}/topic-sizes", get(cluster::topic_sizes))
        .route("/clusters/{c}/broker-load", get(cluster::broker_load))
        .route("/clusters/{c}/quorum", get(cluster::quorum))
        .route("/clusters/{c}/features", get(cluster::features))
        .route("/clusters/{c}/reassignment-plan", post(cluster::reassignment_plan))
        .route("/clusters/{c}/topics/{name}/messages", get(messages).post(produce::produce).delete(admin::delete_records))
        .route("/clusters/{c}/topics/{name}/messages/export", get(export::csv))
        .route("/clusters/{c}/topics/{name}/analysis", get(analysis::run))
        .route("/clusters/{c}/topics/{name}/messages/{partition}/{offset}", get(message))
        .route("/clusters/{c}/messages", get(multi::stream))
        .route("/clusters/{c}/topics/{name}/copy", post(multi::copy))
        .route("/clusters/{c}/groups", get(groups))
        .route("/clusters/{c}/groups/{id}", get(group).delete(admin::delete_group))
        .route("/clusters/{c}/groups/{id}/offsets", post(admin::reset_offsets).delete(admin::delete_group_offsets))
        .route("/clusters/{c}/groups/{id}/config", get(admin::group_config).patch(admin::alter_group_config))
        .route("/clusters/{c}/cruise-control/state", get(cruise::state))
        .route("/clusters/{c}/cruise-control/tasks", get(cruise::tasks))
        .route("/clusters/{c}/cruise-control/rebalance", post(cruise::rebalance))
        .route("/clusters/{c}/cruise-control/stop", post(cruise::stop))
        .route("/clusters/{c}/client-metrics", get(admin::client_metrics))
        .route("/clusters/{c}/client-metrics/{name}/config", get(admin::client_metrics_config).patch(admin::alter_client_metrics))
        .route("/clusters/{c}/group-lags", get(admin::group_lags))
        .route("/clusters/{c}/brokers/{id}/config", get(admin::broker_config).patch(admin::alter_broker_config))
        .route("/clusters/{c}/log-dirs", get(admin::log_dirs).post(cluster::move_replica))
        .route("/clusters/{c}/reassignments", get(admin::reassignments).post(admin::reassign).put(cluster::reassign_all))
        .route("/clusters/{c}/acls", get(admin::acls).post(admin::create_acl).delete(admin::delete_acl))
        .route("/clusters/{c}/scram", get(admin::scram_users))
        .route("/clusters/{c}/scram/{user}", put(admin::upsert_scram).delete(admin::delete_scram))
        .route("/clusters/{c}/schemas", get(schemas::list))
        .route("/clusters/{c}/schema-contexts", get(schemas::contexts))
        .route("/clusters/{c}/acl-sync", post(admin::sync_acls))
        .route("/clusters/{c}/ksql/objects", get(ksql::objects))
        .route("/clusters/{c}/connect/{connect}/plugins/{class}/config", get(connect::plugin_config))
        .route("/clusters/{c}/connect/{connect}/connectors/{name}/offsets", get(connect::offsets).delete(connect::reset_offsets))
        .route("/clusters/{c}/schemas/{subject}", get(schemas::detail).post(schemas::register).delete(schemas::delete))
        .route("/clusters/{c}/schemas/{subject}/check", post(schemas::check))
        .route("/clusters/{c}/schemas/{subject}/compatibility", put(schemas::set_compatibility))
        .route("/clusters/{c}/schemas/{subject}/versions/{version}", axum::routing::delete(schemas::delete_version))
        .route("/clusters/{c}/schema-parse", post(schemas::parse))
        .route("/filter/check", post(check_filter))
        .route("/clusters/{c}/schema-compatibility", get(schemas::global_compatibility).put(schemas::set_global_compatibility))
        .route("/audit", get(ops::audit))
        .route("/alerts", get(ops::alerts))
        .route("/clusters/{c}/health", get(ops::health))
        .route("/clusters/{c}/graphs", get(ops::graphs))
        .route("/clusters/{c}/catalog", get(ops::catalog))
        .route("/clusters/{c}/topics/{name}/meta", get(ops::topic_meta))
        .route("/clusters/{c}/topics/{name}/sql", post(sql::run))
        .route("/settings", get(settings::get))
        .route("/settings/config", get(settings::config).put(settings::apply))
        .route("/settings/config/check", post(settings::check))
        .route("/settings/files", post(settings::upload))
        .route("/assistant", get(assistant::info).post(assistant::chat))
        .route("/requests", get(requests::list).post(requests::create))
        .route("/requests/{id}/approve", post(requests::approve))
        .route("/requests/{id}/reject", post(requests::reject))
        .route("/openapi.json", get(openapi::get))
        .route("/clusters/{c}/history", get(history))
        .route("/clusters/{c}/topics/{name}/history", get(topic_history))
        .route("/clusters/{c}/groups/{id}/history", get(group_history))
        .route("/clusters/{c}/broker-metrics", get(broker_metrics))
        .route("/clusters/{c}/search", get(search::run))
        .route("/clusters/{c}/search/messages", get(search::messages))
        .route("/clusters/{c}/connect", get(connect::list))
        .route("/clusters/{c}/connect-clusters", get(connect::clusters))
        .route("/clusters/{c}/connect/{connect}/plugins", get(connect::plugins))
        .route("/clusters/{c}/connect/{connect}/validate", post(connect::validate))
        .route("/clusters/{c}/connect/{connect}/connectors", post(connect::create))
        .route("/clusters/{c}/connect/{connect}/connectors/{name}", get(connect::detail).delete(connect::delete))
        .route("/clusters/{c}/connect/{connect}/connectors/{name}/config", put(connect::set_config))
        .route("/clusters/{c}/connect/{connect}/connectors/{name}/tasks/{task}/restart", post(connect::restart_task))
        .route("/clusters/{c}/connect/{connect}/connectors/{name}/{action}", post(connect::act))
        .route("/clusters/{c}/ksql", get(ksql::info).post(ksql::run))
        .route("/clusters/{c}/quotas", get(admin::quotas).post(admin::alter_quota))
        .route("/clusters/{c}/transactions", get(admin::transactions))
        .route("/clusters/{c}/transactions/{id}", get(admin::transaction))
        .fallback(|| async { ApiError::not_found("endpoint") })
}

/// The answer to a check.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct Verdict {
    /// Why the input was refused; null when it is fine.
    error: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub(crate) struct FilterText {
    filter: String,
}

/// Compiles a message filter without reading anything.
async fn check_filter(_: Access, Json(b): Json<FilterText>) -> Json<Verdict> {
    Json(Verdict { error: Filter::compile(&b.filter, Masks::default()).err() })
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClusterRef {
    name: String,
    bootstrap: String,
    /// Which integrations are configured, so the frontend can hide the rest.
    schema_registry: bool,
    connect: bool,
    ksql: bool,
    cruise_control: bool,
    /// Messages can be searched by their text.
    message_index: bool,
    /// Takes no changes.
    read_only: bool,
}

pub(crate) async fn clusters(State(s): S, a: Access) -> Json<Vec<ClusterRef>> {
    let visible = s.configs().filter(|c| a.sees_cluster(&c.name));
    Json(
        visible
            .map(|c| ClusterRef {
                name: c.name.clone(),
                bootstrap: c.bootstrap.clone(),
                schema_registry: c.schema_registry.is_some() || c.glue_schema_registry.is_some(),
                connect: !c.connect.is_empty(),
                ksql: c.ksql.is_some(),
                cruise_control: c.cruise_control.is_some(),
                message_index: s.message_index.as_ref().is_some_and(|i| crate::rbac::glob(&i.clusters, &c.name)),
                read_only: c.read_only,
            })
            .collect(),
    )
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Overview {
    #[serde(flatten)]
    cluster: Cluster,
    topics: usize,
    groups: usize,
}

pub(crate) async fn overview(State(s): S, a: Access, Path(c): Path<String>) -> R<Overview> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let (cluster, topics, groups) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups())?;
    let topics = topics.iter().filter(|t| a.allowed(&c, Resource::Topic, Action::View, t)).count();
    let groups = groups.iter().filter(|g| a.allowed(&c, Resource::Consumer, Action::View, &g.id)).count();
    Ok(Json(Overview { cluster, topics, groups }))
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "History")]
struct HistoryReply {
    interval_secs: u64,
    samples: Vec<crate::stats::Sample>,
}

/// Cluster-wide totals over time, from the stats scheduler. They count every topic and group, so
/// a caller who may not view all of them gets no samples.
async fn history(State(s): S, a: Access, Path(c): Path<String>) -> R<HistoryReply> {
    a.cluster(&c)?;
    let whole = a.all(&c, Resource::Topic, Action::View) && a.all(&c, Resource::Consumer, Action::View);
    let samples = if whole { s.history(&c)?.samples() } else { vec![] };
    Ok(Json(HistoryReply { interval_secs: s.stats_interval.as_secs(), samples }))
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "Series")]
struct SeriesReply {
    interval_secs: u64,
    /// A run of an unchanged value is given as its first and last sample only.
    points: Vec<crate::stats::Point>,
}

/// The sum of the topic's end offsets over time; its growth is the produce rate.
async fn topic_history(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<SeriesReply> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    Ok(Json(SeriesReply { interval_secs: s.stats_interval.as_secs(), points: s.history(&c)?.topics.points(&name) }))
}

/// The group's lag over time, over all of its topics.
async fn group_history(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> R<SeriesReply> {
    a.check(&c, Resource::Consumer, Action::View, &id)?;
    Ok(Json(SeriesReply { interval_secs: s.stats_interval.as_secs(), points: s.history(&c)?.groups.points(&id) }))
}

/// What each broker's metrics endpoint answered last; empty when the cluster is not scraped.
async fn broker_metrics(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<crate::scrape::BrokerSummary>> {
    a.cluster(&c)?;
    Ok(Json(s.scraped(&c).iter().map(|(id, m)| m.summary(*id)).collect()))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub(crate) struct ListQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    page: usize,
    size: Option<usize>,
    #[serde(default)]
    internal: bool,
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "PageOf{T}")]
pub(crate) struct Page<T> {
    total: usize,
    items: Vec<T>,
}

/// Filters and pages on names first, then describes only the requested page.
#[derive(Deserialize, schemars::JsonSchema)]
pub(crate) struct Labelled {
    /// Only topics the catalog gives this label.
    label: Option<String>,
}

pub(crate) async fn topics(State(s): S, a: Access, Path(c): Path<String>, Query(q): Query<ListQuery>, Query(l): Query<Labelled>) -> R<Page<TopicSummary>> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let needle = q.q.to_lowercase();
    let mut names = b.topic_names().await?;
    names.retain(|n| (q.internal || !n.starts_with("__")) && n.to_lowercase().contains(&needle) && a.allowed(&c, Resource::Topic, Action::View, n));
    if let Some(label) = &l.label {
        names.retain(|n| s.catalog(&c, n).is_some_and(|e| e.labels.contains(label)));
    }
    names.sort();
    let total = names.len();
    let size = q.size.unwrap_or(50).clamp(1, 500);
    let page: Vec<String> = names.into_iter().skip(q.page.saturating_mul(size)).take(size).collect();
    let items = b.topics(&page).await?.iter().map(Topic::summary).collect();
    Ok(Json(Page { total, items }))
}

pub(crate) async fn topic(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Topic> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    let b = s.backend(&c).await?;
    let t = b.topics(std::slice::from_ref(&name)).await?.pop();
    Ok(Json(t.ok_or_else(|| ApiError::not_found(format!("topic {name}")))?))
}

/// Serde, then mask. Under a mask nothing may fall back to the backend's raw text,
/// so bytes that do not fit the serde are masked as plain text instead.
/// Decoders that need more than the bytes: a registry, or configured schema files.
pub(crate) struct Ext {
    key: Option<Decoder>,
    value: Option<Decoder>,
}

fn decoders(key: Format, value: Format, masks: Masks, registry: Option<&Ext>, opts: &ottla_serde::Options) -> Decoders {
    let decoder = |f: Format, mask: Option<Mask>, value: bool| -> Option<Decoder> {
        let framed = registry.and_then(|e| if value { e.value.clone() } else { e.key.clone() });
        let opts = opts.clone();
        // Unmasked UTF-8 String is the backend's default rendering.
        (f != Format::String || mask.is_some() || opts.changes_strings()).then(|| {
            Arc::new(move |b: &[u8], key: Option<&[u8]>| {
                let text = match &framed {
                    Some(d) => d(b, key),
                    None => f.decode_with(if value { Part::Value { key } } else { Part::Key }, b, &opts),
                };
                match &mask {
                    // Schemaless protobuf names fields by number, which a rule naming fields would miss.
                    Some(m) if f == Format::ProtobufRaw => Some(m.whole(&text.unwrap_or_else(|| String::from_utf8_lossy(b).into_owned()))),
                    Some(m) => Some(m.apply(&text.unwrap_or_else(|| String::from_utf8_lossy(b).into_owned()))),
                    None => text,
                }
            }) as Decoder
        })
    };
    Decoders { key: decoder(key, masks.key, false), value: decoder(value, masks.value, true) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mask_also_covers_bytes_the_serde_rejects() {
        #[derive(Deserialize)]
        struct C {
            masking: Vec<crate::masking::Rule>,
        }
        let c: C = toml::from_str("[[masking]]\ntype = \"mask\"\ntopic_values = \"*\"").unwrap();
        let d = decoders(Format::Int32, Format::Int32, Masks::for_topic(&c.masking, "t"), None, &Default::default());
        let value = d.value.unwrap();
        assert_eq!(value(&7i32.to_be_bytes(), None).unwrap(), "n");
        assert_eq!(value(b"Ab1", None).unwrap(), "Xxn");
        // A field rule cannot be side-stepped by reading protobuf without its schema: 0a 02 41 62 is field 1 = "Ab".
        let c: C = toml::from_str("[[masking]]\ntype = \"mask\"\nfields = [\"card\"]\ntopic_values = \"*\"").unwrap();
        let raw = decoders(Format::String, Format::ProtobufRaw, Masks::for_topic(&c.masking, "t"), None, &Default::default()).value.unwrap();
        assert!(!raw(&[0x0a, 0x02, 0x41, 0x62], None).unwrap().contains("Ab"));
        // Keys are not covered here: a misfit is reported, to be shown as text.
        assert_eq!(d.key.unwrap()(b"Ab1", None), None);
    }
}

/// The cluster's registry when either side asks for it; an error when it does and none is configured.
fn registry_for(s: &AppState, a: &Access, cluster: &str, topic: &str, key: Format, value: Format) -> Result<Option<Ext>, ApiError> {
    // The topic's own subjects come with reading it; any other schema is for those who may view its subject.
    let may = || -> Option<crate::registry::May> {
        if a.all(cluster, Resource::Schema, Action::View) {
            return None;
        }
        // Only the two names that are the topic's for sure: "<topic>-<record>" could as well be another topic's.
        let (a, cluster, own) = (a.clone(), cluster.to_string(), [format!("{topic}-key"), format!("{topic}-value")]);
        Some(Arc::new(move |subject: &str| own.iter().any(|o| o == subject) || a.allowed(&cluster, Resource::Schema, Action::View, subject)))
    };
    let pick = |f: Format, is_key: bool| -> Result<Option<Decoder>, ApiError> {
        Ok(match f {
            Format::SchemaRegistry => Some(s.registry(cluster)?.decoder(may())),
            Format::ProtobufFile => {
                let desc = s.proto(cluster, topic, is_key)?;
                Some(Arc::new(move |b: &[u8], _key: Option<&[u8]>| ottla_serde::protofile::decode(&desc, b)))
            }
            Format::Wasm => {
                let plugin = s.wasm(cluster, topic)?;
                Some(Arc::new(move |b: &[u8], _key: Option<&[u8]>| plugin.decode(b, is_key)))
            }
            _ => None,
        })
    };
    let ext = Ext { key: pick(key, true)?, value: pick(value, false)? };
    Ok((ext.key.is_some() || ext.value.is_some()).then_some(ext))
}

/// How the message index renders a topic's records: its own schemas, the cluster's masks.
pub(crate) fn index_decoders(s: &AppState, cluster: &str, topic: &str) -> Decoders {
    let own = [format!("{topic}-key"), format!("{topic}-value")];
    let may: crate::registry::May = Arc::new(move |subject: &str| own.iter().any(|o| o == subject));
    let registry = s.registry(cluster).ok();
    let ext = registry.as_ref().map(|r| {
        let d = r.decoder(Some(may));
        Ext { key: Some(d.clone()), value: Some(d) }
    });
    let f = if ext.is_some() { Format::SchemaRegistry } else { Format::String };
    decoders(f, f, s.masks(cluster, topic), ext.as_ref(), &Default::default())
}

/// How often an open live tail is asked whether it may still run.
const TAIL_CHECK: std::time::Duration = std::time::Duration::from_secs(30);

/// Resolves, with why, once a live tail has lost what let it start: the session, the role, or the
/// configuration its cluster and masks came from.
pub(crate) async fn lapsed(shared: crate::state::Shared, started: Arc<AppState>, uri: axum::http::Uri, headers: axum::http::HeaderMap, cluster: String, topic: String) -> String {
    use axum::extract::FromRequestParts;
    loop {
        tokio::time::sleep(TAIL_CHECK).await;
        if !Arc::ptr_eq(&shared.get(), &started) {
            return "the configuration changed; start the tail again".into();
        }
        let (mut parts, ()) = axum::http::Request::new(()).into_parts();
        (parts.uri, parts.headers) = (uri.clone(), headers.clone());
        if !Access::from_request_parts(&mut parts, &shared).await.is_ok_and(|a| a.allowed(&cluster, Resource::Topic, Action::MessagesRead, &topic)) {
            return "access to the topic has ended".into();
        }
    }
}

/// Records buffered between Kafka and a slow client; a full buffer pauses fetching.
const MESSAGE_BUFFER: usize = 64;

#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MessagesQuery {
    #[serde(default)]
    mode: Mode,
    /// Comma-separated ids; all when absent.
    partitions: Option<String>,
    offset: Option<i64>,
    /// Epoch milliseconds.
    timestamp: Option<i64>,
    /// `partition:offset,...` from a previous `done` event.
    cursor: Option<String>,
    /// Last offset to read, inclusive.
    to_offset: Option<i64>,
    /// Epoch milliseconds; see [`Until::Timestamp`].
    to_timestamp: Option<i64>,
    limit: Option<usize>,
    #[serde(default)]
    key_serde: Format,
    #[serde(default)]
    value_serde: Format,
    /// CEL expression; see [`crate::filter`].
    filter: Option<String>,
    /// Character encoding the string serde reads, as a WHATWG label (`utf-16le`, `euc-kr`, ...); UTF-8 when absent.
    encoding: Option<String>,
    /// The hex serde writes `A-F` instead of `a-f`.
    #[serde(default)]
    hex_upper: bool,
    /// Put between the bytes the hex serde writes, e.g. `:` or a space.
    hex_sep: Option<String>,
}

impl MessagesQuery {
    /// `max` caps the page size.
    fn parse(self, masks: Masks, max: usize, registry: Option<&Ext>) -> Result<MessageQuery, ApiError> {
        fn num<T: std::str::FromStr>(s: &str) -> Result<T, ApiError> {
            s.trim().parse().map_err(|_| ApiError::bad_request(format!("not a number: {s:?}")))
        }
        let partitions = self.partitions.iter().flat_map(|s| s.split(',')).filter(|s| !s.is_empty()).map(num).collect::<Result<_, _>>()?;
        let cursor = self.cursor.map(|c| {
            let pair = |kv: &str| {
                let (p, o) = kv.split_once(':').ok_or_else(|| ApiError::bad_request("cursor must be partition:offset,..."))?;
                Ok::<_, ApiError>((num(p)?, num(o)?))
            };
            c.split(',').filter(|s| !s.is_empty()).map(pair).collect::<Result<_, _>>()
        });
        let seek = match (cursor.transpose()?, self.offset, self.timestamp) {
            (Some(c), None, None) => Some(Seek::Cursor(c)),
            (None, Some(o), None) => Some(Seek::Offset(o)),
            (None, None, Some(t)) => Some(Seek::Timestamp(t)),
            (None, None, None) => None,
            _ => return Err(ApiError::bad_request("give at most one of cursor, offset, timestamp")),
        };
        let until = match (self.to_offset, self.to_timestamp) {
            (Some(o), None) => Some(Until::Offset(o)),
            (None, Some(t)) => Some(Until::Timestamp(t)),
            (None, None) => None,
            _ => return Err(ApiError::bad_request("give at most one of toOffset, toTimestamp")),
        };
        let opts = ottla_serde::Options::new(self.encoding.as_deref(), self.hex_upper, self.hex_sep.as_deref()).map_err(ApiError::bad_request)?;
        let decode = decoders(self.key_serde, self.value_serde, masks, registry, &opts);
        Ok(MessageQuery { mode: self.mode, partitions, seek, until, limit: self.limit.unwrap_or(100).clamp(1, max), filter: None, decode, full: false })
    }
}

/// The most a collected page weighs, in bytes of keys and values; it is held whole in memory.
const COLLECT_BYTES: usize = 128 << 20;

/// One bounded page, collected: for callers that cannot take a stream.
/// `full` asks for whole keys and values instead of previews.
pub(crate) async fn collect_messages(s: &Arc<AppState>, a: &Access, c: &str, name: &str, mut q: MessagesQuery, max: usize, full: bool) -> Result<(Vec<Message>, Option<Done>), ApiError> {
    a.check(c, Resource::Topic, Action::MessagesRead, name)?;
    if q.mode == Mode::Tailing {
        return Err(ApiError::bad_request("a live tail has no end to collect"));
    }
    let masks = s.masks(c, name);
    let filter = q.filter.take().filter(|f| !f.trim().is_empty()).map(|f| Filter::compile(&f, masks.clone())).transpose().map_err(ApiError::bad_request)?;
    let registry = registry_for(s, a, c, name, q.key_serde, q.value_serde)?;
    let mut query = q.parse(masks, max, registry.as_ref())?;
    query.full = full;
    query.filter = filter.map(|f| f.with_decoders(query.decode.clone()).into_record_filter());
    let b = s.backend(c).await?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
    let topic = name.to_string();
    let read = tokio::spawn(async move { b.messages(&topic, query, tx).await });
    let (mut messages, mut done, mut weight) = (vec![], None, 0);
    while let Some(e) = rx.recv().await {
        match e {
            MessageEvent::Message(m) => {
                // What the record holds, the empty ones too: a header with nothing in it still takes its place.
                let header = |h: &ottla_kafka::model::Header| size_of_val(h) + h.key.capacity() + h.value.as_ref().map_or(0, String::capacity);
                weight += size_of_val(&m) + m.key.as_ref().map_or(0, String::capacity) + m.value.as_ref().map_or(0, String::capacity) + m.headers.iter().map(header).sum::<usize>();
                if weight > COLLECT_BYTES {
                    // Dropping the receiver ends the read.
                    return Err(ApiError::bad_request(format!("the records are over {} MiB together; narrow the range or lower the limit", COLLECT_BYTES >> 20)));
                }
                messages.push(m)
            }
            MessageEvent::Done(d) => done = Some(d),
            MessageEvent::Error(e) => return Err(ApiError::bad_request(e)),
            MessageEvent::Progress { .. } => {}
        }
    }
    read.await.map_err(|e| ApiError::bad_request(e.to_string()))??;
    Ok((messages, done))
}

/// Server-sent events: `message` per record, then `done` (bounded modes) or `error`.
/// Closing the connection stops the read; a live tail also stops when the caller's access ends.
async fn messages(
    State(s): S,
    State(shared): State<crate::state::Shared>,
    a: Access,
    sent: axum::http::request::Parts,
    Path((c, name)): Path<(String, String)>,
    Query(mut q): Query<MessagesQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    let masks = s.masks(&c, &name);
    let filter = q.filter.take().filter(|f| !f.trim().is_empty()).map(|f| Filter::compile(&f, masks.clone()));
    let registry = registry_for(&s, &a, &c, &name, q.key_serde, q.value_serde)?;
    let mut query = q.parse(masks, 1000, registry.as_ref())?;
    let b = s.backend(&c).await?;
    let (tx, rx) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
    let live = (query.mode == Mode::Tailing).then(|| s.live_read(&a.user));
    let ended = (query.mode == Mode::Tailing).then(|| lapsed(shared, s.clone(), sent.uri, sent.headers, c.clone(), name.clone()));
    tokio::spawn(async move {
        // A bad filter is user input, reported in-band: EventSource cannot read an error status body.
        let read = async {
            let _held = live.transpose()?;
            query.filter = filter.transpose()?.map(|f| f.with_decoders(query.decode.clone()).into_record_filter());
            b.messages(&name, query, tx.clone()).await.map_err(|e| e.to_string())
        };
        let outcome = match ended {
            Some(ended) => tokio::select! { r = read => r, why = ended => Err(why) },
            None => read.await,
        };
        if let Err(e) = outcome {
            let _ = tx.send(MessageEvent::Error(e)).await;
        }
    });
    let stream = ReceiverStream::new(rx).map(|e| {
        let event = match &e {
            MessageEvent::Message(m) => Event::default().event("message").json_data(m),
            MessageEvent::Progress { scanned } => Event::default().event("progress").json_data(serde_json::json!({ "scanned": scanned })),
            MessageEvent::Done(d) => Event::default().event("done").json_data(d),
            MessageEvent::Error(msg) => Event::default().event("error").json_data(serde_json::json!({ "error": msg })),
        };
        Ok(event.unwrap_or_else(|e| Event::default().event("error").data(e.to_string())))
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct SerdeQuery {
    #[serde(default)]
    key_serde: Format,
    #[serde(default)]
    value_serde: Format,
    encoding: Option<String>,
    #[serde(default)]
    hex_upper: bool,
    hex_sep: Option<String>,
}

async fn message(State(s): S, a: Access, Path((c, name, partition, offset)): Path<(String, String, i32, i64)>, Query(q): Query<SerdeQuery>) -> R<Message> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    let registry = registry_for(&s, &a, &c, &name, q.key_serde, q.value_serde)?;
    let opts = ottla_serde::Options::new(q.encoding.as_deref(), q.hex_upper, q.hex_sep.as_deref()).map_err(ApiError::bad_request)?;
    let decode = decoders(q.key_serde, q.value_serde, s.masks(&c, &name), registry.as_ref(), &opts);
    Ok(Json(s.backend(&c).await?.message(&name, partition, offset, &decode).await?))
}

pub(crate) async fn group(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> R<GroupDetail> {
    a.check(&c, Resource::Consumer, Action::View, &id)?;
    let mut g = s.backend(&c).await?.group(&id).await?;
    // Offsets, assignments and the topology name topics; show only the ones this caller may see.
    let seen = |t: &String| a.allowed(&c, Resource::Topic, Action::View, t);
    g.offsets.retain(|o| seen(&o.topic));
    g.members.iter_mut().for_each(|m| m.assignments.retain(|x| seen(&x.topic)));
    for t in g.topology.iter_mut().flat_map(|t| &mut t.subtopologies) {
        [&mut t.source_topics, &mut t.repartition_source_topics, &mut t.repartition_sink_topics, &mut t.changelog_topics].into_iter().for_each(|l| l.retain(seen));
    }
    Ok(Json(g))
}

pub(crate) async fn groups(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Group>> {
    a.cluster(&c)?;
    let mut groups = s.backend(&c).await?.groups().await?;
    groups.retain(|g| a.allowed(&c, Resource::Consumer, Action::View, &g.id));
    Ok(Json(groups))
}
