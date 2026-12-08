//! Looking after a cluster: what is wrong with it, what alerts watch it, and who did what.

use axum::Json;
use axum::extract::{Path, Query, State};
use futures_util::StreamExt;
use ottla_kafka::admin::{ConfigEntry, ConfigTarget};
use ottla_kafka::model::Topic;
use serde::{Deserialize, Serialize};

use super::{R, S};
use crate::alerts::RuleState;
use crate::audit::Entry;
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::stats::Point;

/// Topics whose configuration is read for the health check; beyond these only replication is looked at.
const CONFIGS: usize = 200;

/// A topic that got nothing for this long is called idle.
const IDLE_MS: u64 = 6 * 3600 * 1000;

#[derive(Debug, PartialEq, Serialize, schemars::JsonSchema)]
pub struct Finding {
    /// critical, warning or info
    severity: &'static str,
    /// offline, under_replicated, unreplicated, min_isr, unclean_election, empty or idle
    check: &'static str,
    topic: String,
    detail: String,
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Health {
    /// Most severe first.
    findings: Vec<Finding>,
    topics: usize,
    /// Topics whose configuration was read too.
    configs_read: usize,
}

fn replication(t: &Topic, brokers: usize) -> Vec<Finding> {
    let parts = t.partitions.len();
    let count = |f: &dyn Fn(&ottla_kafka::model::Partition) -> bool| t.partitions.iter().filter(|p| f(p)).count();
    let finding = |severity, check, detail: String| Finding { severity, check, topic: t.name.clone(), detail };
    let mut out = vec![];
    match count(&|p| p.leader.is_none()) {
        0 => {}
        n => out.push(finding("critical", "offline", format!("{n} of {parts} partitions have no leader"))),
    }
    match count(&|p| p.isr.len() < p.replicas.len()) {
        0 => {}
        n => out.push(finding("warning", "under_replicated", format!("{n} of {parts} partitions have replicas out of sync"))),
    }
    if brokers > 1 && !t.internal && !t.name.starts_with("__") && t.partitions.iter().any(|p| p.replicas.len() == 1) {
        out.push(finding("warning", "unreplicated", "replication factor 1: losing one broker loses the data".into()));
    }
    if parts > 0 && t.partitions.iter().all(|p| p.start_offset.is_some() && p.start_offset == p.end_offset) {
        out.push(finding("info", "empty", "holds no records".into()));
    }
    out
}

fn durability(t: &Topic, config: &[ConfigEntry]) -> Vec<Finding> {
    let value = |name: &str| config.iter().find(|e| e.name == name).and_then(|e| e.value.as_deref());
    let rf = t.partitions.iter().map(|p| p.replicas.len()).min().unwrap_or(0);
    let finding = |severity, check, detail: String| Finding { severity, check, topic: t.name.clone(), detail };
    let mut out = vec![];
    match value("min.insync.replicas").and_then(|v| v.parse::<usize>().ok()) {
        Some(m) if m > rf => out.push(finding("critical", "min_isr", format!("min.insync.replicas {m} is above the replication factor {rf}: writes with acks=all fail"))),
        Some(m) if m == rf && rf > 1 => out.push(finding("warning", "min_isr", format!("min.insync.replicas equals the replication factor {rf}: one broker down stops writes with acks=all"))),
        _ => {}
    }
    if value("unclean.leader.election.enable") == Some("true") {
        out.push(finding("warning", "unclean_election", "unclean leader election is on: an out-of-sync replica may take over and lose records".into()));
    }
    out
}

/// Whether the topic's end offsets stood still for as long as this server has watched, and that long enough to say so.
fn idle(points: &[Point]) -> Option<u64> {
    let (first, last) = (points.first()?, points.last()?);
    (last.v > 0 && points.iter().all(|p| p.v == first.v) && last.ts - first.ts >= IDLE_MS).then_some((last.ts - first.ts) / 3_600_000)
}

/// What looks wrong or risky in the topics the caller may see.
pub async fn health(State(s): S, a: Access, Path(c): Path<String>) -> R<Health> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let (info, mut names) = tokio::try_join!(b.cluster(), b.topic_names())?;
    names.retain(|n| a.allowed(&c, Resource::Topic, Action::View, n));
    names.sort();
    let topics = b.topics(&names).await?;
    let mut findings: Vec<Finding> = topics.iter().flat_map(|t| replication(t, info.brokers.len())).collect();
    let history = s.history(&c)?;
    for t in topics.iter().filter(|t| !t.name.starts_with("__")) {
        if let Some(hours) = idle(&history.topics.points(&t.name)) {
            findings.push(Finding { severity: "info", check: "idle", topic: t.name.clone(), detail: format!("no new records in the {hours} h this server has watched it") });
        }
    }
    let read: Vec<&Topic> = topics.iter().filter(|t| !t.name.starts_with("__")).take(CONFIGS).collect();
    let fetch = |name: String| {
        let b = b.clone();
        async move { b.configs(&ConfigTarget::Topic(name)).await }
    };
    let asked: Vec<String> = read.iter().map(|t| t.name.clone()).collect();
    let configs = futures_util::stream::iter(asked).map(fetch).buffered(16).collect::<Vec<_>>().await;
    let mut configs_read = 0;
    for (t, config) in read.iter().zip(configs) {
        if let Ok(config) = config {
            configs_read += 1;
            findings.extend(durability(t, &config));
        }
    }
    let rank = |f: &Finding| ["critical", "warning", "info"].iter().position(|s| *s == f.severity);
    findings.sort_by(|x, y| (rank(x), &x.topic).cmp(&(rank(y), &y.topic)));
    Ok(Json(Health { findings, topics: topics.len(), configs_read }))
}

/// The alert rules of the clusters the caller sees, and what each has firing.
pub async fn alerts(State(s): S, a: Access) -> Json<Vec<RuleState>> {
    Json(s.alerts.report(|c| a.sees_cluster(c), |c, g| a.allowed(c, Resource::Consumer, Action::View, g)))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct AuditQuery {
    /// Looked for in the user, resource, action and name.
    #[serde(default)]
    q: String,
    /// Only what was refused.
    #[serde(default)]
    denied: bool,
    /// 200 when absent, at most 5000.
    limit: Option<usize>,
}

/// The newest audit records this server remembers, of the clusters whose audit trail the caller may view.
/// Records about no cluster, such as sign-ins, need that on every cluster.
pub async fn audit(State(s): S, a: Access, Query(q): Query<AuditQuery>) -> R<Vec<Entry>> {
    let may = |c: &str| a.allowed(c, Resource::Audit, Action::View, "");
    let (some, all) = (s.configs().any(|c| may(&c.name)), s.configs().all(|c| may(&c.name)));
    if !some {
        return Err(ApiError::forbidden());
    }
    let needle = q.q.to_lowercase();
    let hit = |e: &Entry| [&e.user, &e.resource, &e.action, &e.name, &e.cluster].iter().any(|f| f.to_lowercase().contains(&needle));
    let seen = |e: &Entry| if e.cluster.is_empty() { all } else { may(&e.cluster) };
    Ok(Json(s.audit.recent().into_iter().filter(|e| seen(e) && (!q.denied || !e.allowed) && hit(e)).take(q.limit.unwrap_or(200).min(5000)).collect()))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Range {
    /// How far back; an hour when absent, at most a week.
    minutes: Option<u64>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct GraphPoint {
    /// Epoch milliseconds.
    ts: u64,
    v: f64,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct GraphSeries {
    /// The series' labels, as PromQL writes them.
    labels: String,
    points: Vec<GraphPoint>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct Graph {
    title: String,
    unit: Option<String>,
    query: String,
    /// At most 8.
    series: Vec<GraphSeries>,
    /// Why Prometheus did not answer this one.
    error: Option<String>,
}

/// What a range query answered, as series.
fn matrix(v: &serde_json::Value) -> Vec<GraphSeries> {
    let series = |r: &serde_json::Value| {
        let labels = r["metric"].as_object()?.iter().filter(|(k, _)| *k != "__name__").map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(", ");
        let point = |p: &serde_json::Value| Some(GraphPoint { ts: (p.get(0)?.as_f64()? * 1000.0) as u64, v: p.get(1)?.as_str()?.parse().ok().filter(|v: &f64| v.is_finite())? });
        Some(GraphSeries { labels, points: r["values"].as_array()?.iter().filter_map(point).collect() })
    };
    v["data"]["result"].as_array().into_iter().flatten().filter_map(series).take(8).collect()
}

/// The configured PromQL graphs, read from the cluster's Prometheus now.
pub async fn graphs(State(s): S, a: Access, Path(c): Path<String>, Query(r): Query<Range>) -> R<Vec<Graph>> {
    a.cluster(&c)?;
    let Some(p) = s.configs().find(|x| x.name == c).and_then(|x| x.prometheus.clone()) else { return Ok(Json(vec![])) };
    let minutes = r.minutes.unwrap_or(60).clamp(1, 7 * 24 * 60);
    let end = crate::auth::now();
    let (start, step) = (end - minutes * 60, (minutes * 60 / 240).max(15));
    let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(15)).build().map_err(|e| ApiError::bad_gateway(e.to_string()))?;
    let url = format!("{}/api/v1/query_range", p.endpoint.url.trim_end_matches('/'));
    let ask = async |g: &crate::config::GraphConfig| {
        let mut req = http.get(&url).query(&[("query", g.query.as_str())]).query(&[("start", start), ("end", end), ("step", step)]);
        if let Some(user) = &p.endpoint.username {
            req = req.basic_auth(user, p.endpoint.password.as_ref());
        }
        let answer = async { req.send().await?.json::<serde_json::Value>().await }.await;
        let (series, error) = match answer {
            Ok(v) if v["status"] == "success" => (matrix(&v), None),
            Ok(v) => (vec![], Some(v["error"].as_str().unwrap_or("the query failed").to_string())),
            Err(e) => (vec![], Some(e.to_string())),
        };
        Graph { title: g.title.clone(), unit: g.unit.clone(), query: g.query.clone(), series, error }
    };
    Ok(Json(futures_util::future::join_all(p.graphs.iter().map(ask)).await))
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct CatalogEntry {
    /// Glob of topic names; the first matching entry describes a topic.
    topics: String,
    owner: Option<String>,
    description: Option<String>,
    labels: Vec<String>,
}

/// Who owns which topics, as the configuration has it.
pub async fn catalog(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<CatalogEntry>> {
    a.cluster(&c)?;
    let entries = s.configs().find(|x| x.name == c).map(|x| x.catalog.as_slice()).unwrap_or_default();
    Ok(Json(entries.iter().map(|e| CatalogEntry { topics: e.topics.clone(), owner: e.owner.clone(), description: e.description.clone(), labels: e.labels.clone() }).collect()))
}

#[derive(Serialize, Default, schemars::JsonSchema)]
pub struct TopicMeta {
    owner: Option<String>,
    description: Option<String>,
    labels: Vec<String>,
    /// Markdown.
    docs: Option<String>,
}

/// The largest document shown.
const DOC_BYTES: u64 = 512 * 1024;

/// A file as it is; in a directory, the topic's own `<topic>.md`.
fn doc_path(configured: &str, topic: &str) -> Option<std::path::PathBuf> {
    let path = std::path::Path::new(configured);
    if !path.is_dir() {
        return Some(path.into());
    }
    // A name is one path component, never a way out of the directory.
    (!topic.contains(['/', '\\']) && topic != "." && topic != "..").then(|| path.join(format!("{topic}.md")))
}

/// The document, when it is a file of at most [`DOC_BYTES`] that, links followed, is still inside a configured directory.
async fn read_doc(configured: &str, path: &std::path::Path) -> Option<String> {
    use tokio::io::AsyncReadExt;
    let real = tokio::fs::canonicalize(path).await.ok()?;
    if std::path::Path::new(configured).is_dir() && !real.starts_with(tokio::fs::canonicalize(configured).await.ok()?) {
        return None;
    }
    let file = tokio::fs::File::open(&real).await.ok()?;
    if !file.metadata().await.ok()?.is_file() {
        return None;
    }
    // Bounded on the read itself: the file can grow after it was looked at.
    let mut text = String::new();
    file.take(DOC_BYTES + 1).read_to_string(&mut text).await.ok()?;
    (text.len() as u64 <= DOC_BYTES).then_some(text)
}

/// What the catalog says about a topic, with its document when there is one.
pub async fn topic_meta(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<TopicMeta> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    let Some(e) = s.catalog(&c, &name) else { return Ok(Json(TopicMeta::default())) };
    let docs = match e.docs.as_deref().and_then(|d| Some((d, doc_path(d, &name)?))) {
        Some((configured, path)) => read_doc(configured, &path).await,
        None => None,
    };
    Ok(Json(TopicMeta { owner: e.owner.clone(), description: e.description.clone(), labels: e.labels.clone(), docs }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_range_answer_becomes_series() {
        let v = serde_json::json!({ "status": "success", "data": { "result": [{ "metric": { "__name__": "up", "job": "kafka" }, "values": [[10.5, "1"], [25, "NaN"], [40, "2.5"]] }] } });
        let s = matrix(&v);
        assert_eq!((s.len(), s[0].labels.as_str(), s[0].points.len(), s[0].points[1].ts, s[0].points[1].v), (1, "job=\"kafka\"", 2, 40_000, 2.5));
    }

    #[test]
    fn a_document_stays_inside_its_directory() {
        let dir = std::env::temp_dir();
        let dir = dir.to_str().unwrap();
        assert_eq!(doc_path(dir, "orders").unwrap(), std::path::Path::new(dir).join("orders.md"));
        assert_eq!(doc_path(dir, ".."), None);
        assert_eq!(doc_path("/etc/ottla/one.md", "anything").unwrap(), std::path::Path::new("/etc/ottla/one.md"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_out_of_the_docs_directory_is_not_followed() {
        let dir = std::env::temp_dir().join(format!("ottla-docs-{}", crate::auth::token().unwrap()));
        std::fs::create_dir_all(dir.join("docs")).unwrap();
        std::fs::write(dir.join("secret.md"), "secret").unwrap();
        std::fs::write(dir.join("docs/orders.md"), "# Orders").unwrap();
        std::os::unix::fs::symlink(dir.join("secret.md"), dir.join("docs/leak.md")).unwrap();
        let docs = dir.join("docs");
        let read = async |topic: &str| read_doc(docs.to_str().unwrap(), &doc_path(docs.to_str().unwrap(), topic).unwrap()).await;
        assert_eq!((read("orders").await.as_deref(), read("leak").await, read("missing").await), (Some("# Orders"), None, None));
        let _ = std::fs::remove_dir_all(&dir);
    }

    use ottla_kafka::model::Partition;

    use super::*;

    fn topic(name: &str, parts: Vec<Partition>) -> Topic {
        Topic { name: name.into(), internal: false, partitions: parts }
    }

    fn part(leader: Option<i32>, replicas: &[i32], isr: &[i32], end: i64) -> Partition {
        Partition { id: 0, leader, replicas: replicas.to_vec(), isr: isr.to_vec(), start_offset: Some(0), end_offset: Some(end) }
    }

    #[test]
    fn replication_findings() {
        let checks = |t: &Topic, brokers| replication(t, brokers).into_iter().map(|f| f.check).collect::<Vec<_>>();
        assert_eq!(checks(&topic("ok", vec![part(Some(1), &[1, 2], &[1, 2], 5)]), 3), [] as [&str; 0]);
        assert_eq!(checks(&topic("bad", vec![part(None, &[1, 2], &[2], 5)]), 3), ["offline", "under_replicated"]);
        assert_eq!(checks(&topic("one", vec![part(Some(1), &[1], &[1], 0)]), 3), ["unreplicated", "empty"]);
        assert_eq!(checks(&topic("one", vec![part(Some(1), &[1], &[1], 3)]), 1), [] as [&str; 0], "a single broker cannot replicate");
    }

    #[test]
    fn durability_findings() {
        let entry = |name: &str, value: &str| ConfigEntry { name: name.into(), value: Some(value.into()), source: "topic", is_default: false, read_only: false, sensitive: false, doc: None };
        let t = topic("t", vec![part(Some(1), &[1, 2], &[1, 2], 5)]);
        let severities = |config: &[ConfigEntry]| durability(&t, config).into_iter().map(|f| f.severity).collect::<Vec<_>>();
        assert_eq!(severities(&[entry("min.insync.replicas", "1")]), [] as [&str; 0]);
        assert_eq!(severities(&[entry("min.insync.replicas", "2"), entry("unclean.leader.election.enable", "true")]), ["warning", "warning"]);
        assert_eq!(severities(&[entry("min.insync.replicas", "3")]), ["critical"]);
    }

    #[test]
    fn a_topic_is_idle_only_after_hours_of_standing_still() {
        let p = |ts, v| Point { ts, v };
        assert_eq!(idle(&[p(0, 7), p(IDLE_MS, 7)]), Some(6));
        assert_eq!(idle(&[p(0, 7), p(IDLE_MS, 8)]), None);
        assert_eq!(idle(&[p(0, 7), p(1000, 7)]), None);
        assert_eq!(idle(&[p(0, 0), p(IDLE_MS, 0)]), None, "an empty topic is reported as empty");
    }
}
