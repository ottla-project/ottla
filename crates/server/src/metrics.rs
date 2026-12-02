//! `GET /metrics`: metrics inferred from cluster metadata, in the Prometheus text format.
//!
//! Authenticated like the API (a Prometheus `bearer_token` works) and filtered by the caller's roles.

use std::fmt::Write;
use std::sync::Arc;

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;

use crate::auth::Access;
use crate::rbac::{Action, Resource};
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
}

async fn gather(s: &Arc<AppState>, a: &Access, c: &str) -> Cluster {
    let mut out = Cluster { name: c.to_string(), ..Default::default() };
    let Ok(b) = s.backend(c).await else { return out };
    let Ok((cluster, names, groups)) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups()) else { return out };
    out.up = true;
    out.brokers = cluster.brokers.len();
    out.controller = cluster.controller_id;
    let names: Vec<String> = names.into_iter().filter(|t| a.allowed(c, Resource::Topic, Action::View, t)).collect();
    for t in b.topics(&names).await.unwrap_or_default() {
        let s = t.summary();
        out.topics.push((s.name, s.partitions, s.out_of_sync_replicas, s.offline_partitions, s.messages));
    }
    let seen = |g: &str| a.allowed(c, Resource::Consumer, Action::View, g);
    out.groups = groups.into_iter().filter(|g| seen(&g.id)).map(|g| (g.id, g.group_type.unwrap_or_else(|| "unknown".into()), g.state.unwrap_or_else(|| "Unknown".into()))).collect();
    for (group, lag) in b.group_lags().await.unwrap_or_default() {
        if seen(&group) {
            out.lags.extend(lag.topics.into_iter().map(|(topic, lag)| (group.clone(), topic, lag)));
        }
    }
    out.topics.sort();
    out.groups.sort();
    out.lags.sort();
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
    o.0
}

pub async fn get(State(s): State<Arc<AppState>>, a: Access) -> impl IntoResponse {
    let names: Vec<String> = s.configs().filter(|c| a.sees_cluster(&c.name)).map(|c| c.name.clone()).collect();
    let clusters = futures_util::future::join_all(names.iter().map(|c| gather(&s, &a, c))).await;
    ([(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], render(&clusters))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_families_together_and_escapes_labels() {
        let up = Cluster { name: "a".into(), up: true, brokers: 3, controller: 1, topics: vec![("t\"x".into(), 2, 1, 0, None)], groups: vec![("g".into(), "share".into(), "Stable".into())], lags: vec![("g".into(), "t".into(), 7)] };
        let text = render(&[up, Cluster { name: "down".into(), ..Default::default() }]);
        assert!(text.contains("ottla_cluster_up{cluster=\"a\"} 1\nottla_cluster_up{cluster=\"down\"} 0\n"));
        assert!(text.contains("ottla_topic_out_of_sync_replicas{cluster=\"a\",topic=\"t\\\"x\"} 1\n"));
        assert!(text.contains("ottla_group_lag{cluster=\"a\",group=\"g\",topic=\"t\"} 7\n"));
        assert!(!text.contains("ottla_topic_messages{"), "an unknown count has no sample");
        assert!(!text.contains("ottla_cluster_brokers{cluster=\"down\"}"));
        assert_eq!(text.matches("# TYPE ottla_group_lag gauge").count(), 1);
    }
}
