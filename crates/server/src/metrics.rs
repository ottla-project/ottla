//! `GET /metrics`: metrics inferred from cluster metadata, in the Prometheus text format.
//!
//! Authenticated like the API (a Prometheus `bearer_token` works) and filtered by the caller's roles.
//! Series scraped from the brokers (`[clusters.metrics]`) follow, with `cluster` and `broker` labels added.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;

use crate::auth::Access;
use crate::rbac::{Action, Resource};
use crate::scrape::Scraped;
use crate::state::AppState;

/// Label values escape backslash, quote and newline.
fn esc(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

struct Out(String);

impl Out {
    fn family(&mut self, name: &str, help: &str) {
        let _ = writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} gauge");
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl std::fmt::Display) {
        let labels: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{}\"", esc(v))).collect();
        let _ = writeln!(self.0, "{name}{{{}}} {value}", labels.join(","));
    }
}

/// One family at a time, as the format wants: all samples of a metric together.
#[derive(Default)]
struct Cluster {
    name: String,
    up: bool,
    brokers: usize,
    controller: i32,
    /// name, partitions, out-of-sync replicas, offline partitions, messages
    topics: Vec<(String, usize, usize, usize, Option<i64>)>,
    /// id, type, state
    groups: Vec<(String, String, String)>,
    /// group, topic, lag
    lags: Vec<(String, String, i64)>,
    /// group, topic, age in seconds of the oldest unfinished record
    ages: Vec<(String, String, f64)>,
    scraped: Scraped,
}

/// Seconds since `at`; 0 without one, and for a producer's clock that runs ahead.
fn age(now: i64, at: Option<i64>) -> f64 {
    at.map_or(0, |at| (now - at).max(0)) as f64 / 1000.0
}

/// Without a caller, everything.
async fn gather(s: &Arc<AppState>, a: Option<&Access>, c: &str) -> Cluster {
    let allowed = |resource, name: &str| a.is_none_or(|a| a.allowed(c, resource, Action::View, name));
    let mut out = Cluster { name: c.to_string(), ..Default::default() };
    let Ok(b) = s.backend(c).await else { return out };
    let Ok((cluster, names, groups)) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups()) else { return out };
    out.up = true;
    out.brokers = cluster.brokers.len();
    out.controller = cluster.controller_id;
    let names: Vec<String> = names.into_iter().filter(|t| allowed(Resource::Topic, t)).collect();
    for t in b.topics(&names).await.unwrap_or_default() {
        let s = t.summary();
        out.topics.push((s.name, s.partitions, s.out_of_sync_replicas, s.offline_partitions, s.messages));
    }
    let seen = |g: &str| allowed(Resource::Consumer, g);
    out.groups = groups.into_iter().filter(|g| seen(&g.id)).map(|g| (g.id, g.group_type.unwrap_or_else(|| "unknown".into()), g.state.unwrap_or_else(|| "Unknown".into()))).collect();
    let (lags, times) = tokio::join!(b.group_lags(), b.share_lag_times());
    for (group, lag) in lags.unwrap_or_default() {
        if seen(&group) {
            out.lags.extend(lag.topics.into_iter().filter(|(topic, _)| allowed(Resource::Topic, topic)).map(|(topic, lag)| (group.clone(), topic, lag)));
        }
    }
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    for (group, topics) in times.unwrap_or_default() {
        if seen(&group) {
            out.ages.extend(topics.into_iter().filter(|(topic, _)| allowed(Resource::Topic, topic)).map(|(topic, at)| (group.clone(), topic, age(now, at))));
        }
    }
    out.topics.sort();
    out.groups.sort();
    out.lags.sort();
    out.ages.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    out.scraped = s.scraped(c);
    // Broker series that name a topic follow the topic's visibility.
    if a.is_some() {
        for m in out.scraped.values_mut() {
            if m.scrape.series.iter().any(|s| s.labels.iter().any(|(k, v)| k == "topic" && !allowed(Resource::Topic, v))) {
                let series = m.scrape.series.iter().filter(|s| s.labels.iter().all(|(k, v)| k != "topic" || allowed(Resource::Topic, v))).cloned().collect();
                *m = Arc::new(crate::scrape::Scrape { types: m.scrape.types.clone(), series }.into());
            }
        }
    }
    out
}

fn render(clusters: &[Cluster]) -> String {
    let mut o = Out(String::new());
    let each = |o: &mut Out, name: &str, help: &str, f: &dyn Fn(&mut Out, &Cluster)| {
        o.family(name, help);
        clusters.iter().for_each(|c| f(o, c));
    };
    each(&mut o, "ottla_cluster_up", "1 when the cluster answered.", &|o, c| o.sample("ottla_cluster_up", &[("cluster", &c.name)], u8::from(c.up)));
    each(&mut o, "ottla_cluster_brokers", "Brokers in the cluster metadata.", &|o, c| {
        if c.up {
            o.sample("ottla_cluster_brokers", &[("cluster", &c.name)], c.brokers);
        }
    });
    each(&mut o, "ottla_cluster_controller", "Id of the active controller.", &|o, c| {
        if c.up {
            o.sample("ottla_cluster_controller", &[("cluster", &c.name)], c.controller);
        }
    });
    type Pick = fn(&(String, usize, usize, usize, Option<i64>)) -> Option<i64>;
    let topic: [(&str, &str, Pick); 4] = [
        ("ottla_topic_partitions", "Partitions of the topic.", |t| Some(t.1 as i64)),
        ("ottla_topic_out_of_sync_replicas", "Replicas outside the ISR.", |t| Some(t.2 as i64)),
        ("ottla_topic_offline_partitions", "Partitions without a leader.", |t| Some(t.3 as i64)),
        ("ottla_topic_messages", "End minus start offset, summed: an upper bound on the record count.", |t| t.4),
    ];
    for (name, help, pick) in topic {
        each(&mut o, name, help, &|o, c| {
            for t in &c.topics {
                if let Some(v) = pick(t) {
                    o.sample(name, &[("cluster", &c.name), ("topic", &t.0)], v);
                }
            }
        });
    }
    each(&mut o, "ottla_group_info", "Groups (classic, consumer, share, streams), with their state.", &|o, c| {
        for (group, kind, state) in &c.groups {
            o.sample("ottla_group_info", &[("cluster", &c.name), ("group", group), ("type", kind), ("state", state)], 1);
        }
    });
    each(&mut o, "ottla_group_lag", "Lag of a group on a topic, over the partitions where it is known; for a share group, the broker's share-partition lag.", &|o, c| {
        for (group, topic, lag) in &c.lags {
            o.sample("ottla_group_lag", &[("cluster", &c.name), ("group", group), ("topic", topic)], lag);
        }
    });
    let help = "Age of the oldest record a share group has not finished, per topic, by the record's timestamp. No sample when it could not be read, which needs READ on the topic.";
    each(&mut o, "ottla_group_lag_seconds", help, &|o, c| {
        for (group, topic, age) in &c.ages {
            o.sample("ottla_group_lag_seconds", &[("cluster", &c.name), ("group", group), ("topic", topic)], age);
        }
    });
    scraped(&mut o, clusters);
    o.0
}

/// The brokers' own series, each metric's samples together across clusters and brokers.
fn scraped(o: &mut Out, clusters: &[Cluster]) {
    /// The metric's type, then cluster, broker and series per sample.
    type Family<'a> = (&'a str, Vec<(&'a str, String, &'a crate::scrape::Series)>);
    let mut by_name: BTreeMap<&str, Family> = BTreeMap::new();
    for c in clusters {
        for (broker, m) in &c.scraped {
            for s in &m.scrape.series {
                let ty = m.scrape.types.get(&s.name).map(String::as_str).filter(|t| ["counter", "gauge"].contains(t)).unwrap_or("untyped");
                by_name.entry(&s.name).or_insert((ty, vec![])).1.push((&c.name, broker.to_string(), s));
            }
        }
    }
    for (name, (ty, samples)) in by_name {
        let _ = writeln!(o.0, "# TYPE {name} {ty}");
        for (cluster, broker, s) in samples {
            let own = s.labels.iter().filter(|(k, _)| k != "cluster" && k != "broker").map(|(k, v)| (k.as_str(), v.as_str()));
            let labels: Vec<(&str, &str)> = [("cluster", cluster), ("broker", broker.as_str())].into_iter().chain(own).collect();
            o.sample(name, &labels, s.value);
        }
    }
}

/// For `a`'s eyes, or everything without a caller.
pub async fn text(s: &Arc<AppState>, a: Option<&Access>) -> String {
    let names: Vec<String> = s.configs().filter(|c| a.is_none_or(|a| a.sees_cluster(&c.name))).map(|c| c.name.clone()).collect();
    render(&futures_util::future::join_all(names.iter().map(|c| gather(s, a, c))).await)
}

pub async fn get(State(s): State<Arc<AppState>>, a: Access) -> impl IntoResponse {
    ([(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], text(&s, Some(&a)).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_families_together_and_escapes_labels() {
        let up = Cluster {
            name: "a".into(),
            up: true,
            brokers: 3,
            controller: 1,
            topics: vec![("t\"x".into(), 2, 1, 0, None)],
            groups: vec![("g".into(), "share".into(), "Stable".into())],
            lags: vec![("g".into(), "t".into(), 7)],
            ages: vec![("g".into(), "done".into(), age(10_000, None)), ("g".into(), "t".into(), age(10_000, Some(900)))],
            scraped: [(2, Arc::new(crate::scrape::parse("# TYPE jvm_threads gauge\njvm_threads 9\nio{topic=\"t\",broker=\"x\"} 1\n").into()))].into(),
        };
        let text = render(&[up, Cluster { name: "down".into(), ..Default::default() }]);
        assert!(text.contains("ottla_cluster_up{cluster=\"a\"} 1\nottla_cluster_up{cluster=\"down\"} 0\n"));
        assert!(text.contains("ottla_topic_out_of_sync_replicas{cluster=\"a\",topic=\"t\\\"x\"} 1\n"));
        assert!(text.contains("ottla_group_lag{cluster=\"a\",group=\"g\",topic=\"t\"} 7\n"));
        assert!(text.contains("ottla_group_lag_seconds{cluster=\"a\",group=\"g\",topic=\"done\"} 0\nottla_group_lag_seconds{cluster=\"a\",group=\"g\",topic=\"t\"} 9.1\n"));
        assert_eq!(age(10_000, Some(10_500)), 0.0, "a clock ahead of ours");
        assert!(!text.contains("ottla_topic_messages{"), "an unknown count has no sample");
        assert!(!text.contains("ottla_cluster_brokers{cluster=\"down\"}"));
        assert_eq!(text.matches("# TYPE ottla_group_lag gauge").count(), 1);
        assert!(text.contains("# TYPE io untyped\nio{cluster=\"a\",broker=\"2\",topic=\"t\"} 1\n# TYPE jvm_threads gauge\njvm_threads{cluster=\"a\",broker=\"2\"} 9\n"), "{text}");
    }
}
