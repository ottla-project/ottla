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
    Json(s.alerts.report(|c| a.sees_cluster(c)))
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

#[cfg(test)]
mod tests {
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
