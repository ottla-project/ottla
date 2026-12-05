//! The stats scheduler: samples each cluster on an interval and keeps a day of history in memory.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::state::AppState;

/// How often a switched-off scheduler looks whether it was switched on.
pub const IDLE: Duration = Duration::from_secs(30);

/// How soon the second round follows the first: a chart needs two samples to draw anything.
const WARMUP: Duration = Duration::from_secs(5);

/// A day at the default interval.
const KEEP: usize = 1440;

#[derive(Serialize, Clone, Copy, Default, Debug, PartialEq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Sample {
    /// Epoch milliseconds.
    pub ts: u64,
    pub brokers: usize,
    pub topics: usize,
    pub partitions: usize,
    pub out_of_sync_replicas: usize,
    pub offline_partitions: usize,
    /// Sum of end offsets over every partition; its growth is the produce rate.
    pub end_offsets: i64,
    pub groups: usize,
    /// Summed lag of every group, where known.
    pub lag: i64,
    /// From the brokers' own metrics, when they are scraped (`[clusters.metrics]`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_in_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_out_per_sec: Option<f64>,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, schemars::JsonSchema)]
pub struct Point {
    /// Epoch milliseconds.
    pub ts: u64,
    pub v: i64,
}

/// One value over time per name. A run of an unchanged value keeps only its first and last
/// sample, so the many idle topics and groups of a large cluster cost two points each.
#[derive(Default)]
pub struct Series(Mutex<HashMap<String, VecDeque<Point>>>);

impl Series {
    /// Records one round; a name that is not in it is gone from the cluster and is forgotten.
    pub fn push(&self, ts: u64, values: impl IntoIterator<Item = (String, i64)>) {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = HashMap::new();
        for (name, v) in values {
            let mut q = all.remove(&name).unwrap_or_default();
            let n = q.len();
            if n >= 2 && q[n - 1].v == v && q[n - 2].v == v {
                q[n - 1].ts = ts;
            } else {
                if n == KEEP {
                    q.pop_front();
                }
                q.push_back(Point { ts, v });
            }
            next.insert(name, q);
        }
        *all = next;
    }

    pub fn points(&self, name: &str) -> Vec<Point> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).get(name).map(|q| q.iter().copied().collect()).unwrap_or_default()
    }

    fn adopt(&self, old: &Series) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = old.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
    }
}

#[derive(Default)]
pub struct History {
    samples: Mutex<VecDeque<Sample>>,
    /// Sum of end offsets per topic.
    pub topics: Series,
    /// Lag per group.
    pub groups: Series,
}

impl History {
    pub fn push(&self, s: Sample) {
        let mut q = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        if q.len() == KEEP {
            q.pop_front();
        }
        q.push_back(s);
    }

    pub fn samples(&self) -> Vec<Sample> {
        self.samples.lock().unwrap_or_else(|e| e.into_inner()).iter().copied().collect()
    }

    /// Takes over what the one before collected, across a configuration change.
    pub fn adopt(&self, old: &History) {
        old.samples().into_iter().for_each(|s| self.push(s));
        self.topics.adopt(&old.topics);
        self.groups.adopt(&old.groups);
    }
}

async fn sample(state: &AppState, cluster: &str) -> Option<()> {
    let history = state.history(cluster).ok()?;
    let b = state.backend(cluster).await.ok()?;
    let (info, names, groups) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups()).ok()?;
    let topics = b.topics(&names).await.ok()?;
    let lags = b.group_lags().await;
    crate::scrape::run(state, cluster, &info.brokers).await;
    let [bytes_in_per_sec, bytes_out_per_sec] = crate::scrape::totals(&state.scraped(cluster));
    let parts = || topics.iter().flat_map(|t| &t.partitions);
    let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
    history.topics.push(ts, topics.iter().map(|t| (t.name.clone(), t.partitions.iter().filter_map(|p| p.end_offset).sum())));
    // A round without lags leaves the groups' series as they are.
    if let Ok(lags) = &lags {
        history.groups.push(ts, lags.iter().map(|(id, l)| (id.clone(), l.lag)));
    }
    let lag_by_group: Option<HashMap<String, i64>> = lags.as_ref().ok().map(|l| l.iter().map(|(id, l)| (id.clone(), l.lag)).collect());
    let sample = Sample {
        ts,
        brokers: info.brokers.len(),
        topics: topics.len(),
        partitions: parts().count(),
        out_of_sync_replicas: parts().map(|p| p.replicas.len().saturating_sub(p.isr.len())).sum(),
        offline_partitions: parts().filter(|p| p.leader.is_none()).count(),
        end_offsets: parts().filter_map(|p| p.end_offset).sum(),
        groups: groups.len(),
        lag: lags.map_or(0, |l| l.values().map(|l| l.lag).sum()),
        bytes_in_per_sec,
        bytes_out_per_sec,
    };
    history.push(sample);
    state.alerts.send(state.alerts.check(cluster, &sample, lag_by_group.as_ref()), ts);
    Some(())
}

/// A cluster that does not answer leaves a gap, not a zero.
pub fn spawn(shared: crate::state::Shared) {
    tokio::spawn(async move {
        let mut first = true;
        loop {
            // Read each round: the configuration can change under us.
            let state = shared.get();
            let every = state.stats_interval;
            if every.is_zero() {
                tokio::time::sleep(IDLE).await;
                continue;
            }
            let started = tokio::time::Instant::now();
            let names: Vec<String> = state.configs().map(|c| c.name.clone()).collect();
            futures_util::future::join_all(names.iter().map(|c| tokio::time::timeout(every.max(Duration::from_secs(10)), sample(&state, c)))).await;
            drop(state);
            tokio::time::sleep_until(started + if first { every.min(WARMUP) } else { every }).await;
            first = false;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_newest_samples() {
        let h = History::default();
        for ts in 0..(KEEP as u64 + 5) {
            h.push(Sample { ts, ..Default::default() });
        }
        let s = h.samples();
        assert_eq!((s.len(), s[0].ts, s[KEEP - 1].ts), (KEEP, 5, KEEP as u64 + 4));
    }

    #[test]
    fn a_series_keeps_the_ends_of_an_unchanged_run_and_forgets_absent_names() {
        let s = Series::default();
        for (ts, a) in [(1, 5), (2, 5), (3, 5), (4, 5), (5, 9), (6, 9)] {
            s.push(ts, [("a".to_string(), a), ("b".to_string(), 0)]);
        }
        let p = |ts, v| Point { ts, v };
        assert_eq!(s.points("a"), [p(1, 5), p(4, 5), p(5, 9), p(6, 9)]);
        assert_eq!(s.points("b"), [p(1, 0), p(6, 0)]);
        s.push(7, [("a".to_string(), 9)]);
        assert_eq!((s.points("a").len(), s.points("b").len()), (4, 0));
    }
}
