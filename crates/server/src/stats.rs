//! The stats scheduler: samples each cluster on an interval and keeps a day of history in memory.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::state::AppState;

/// How often a switched-off scheduler looks whether it was switched on.
pub const IDLE: Duration = Duration::from_secs(30);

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

#[derive(Default)]
pub struct History(Mutex<VecDeque<Sample>>);

impl History {
    pub fn push(&self, s: Sample) {
        let mut q = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if q.len() == KEEP {
            q.pop_front();
        }
        q.push_back(s);
    }

    pub fn samples(&self) -> Vec<Sample> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).iter().copied().collect()
    }
}

async fn sample(state: &AppState, cluster: &str) -> Option<Sample> {
    let b = state.backend(cluster).await.ok()?;
    let (info, names, groups) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups()).ok()?;
    let topics = b.topics(&names).await.ok()?;
    let lags = b.group_lags().await.unwrap_or_default();
    crate::scrape::run(state, cluster, &info.brokers).await;
    let [bytes_in_per_sec, bytes_out_per_sec] = crate::scrape::totals(&state.scraped(cluster));
    let parts = || topics.iter().flat_map(|t| &t.partitions);
    Some(Sample {
        ts: SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64),
        brokers: info.brokers.len(),
        topics: topics.len(),
        partitions: parts().count(),
        out_of_sync_replicas: parts().map(|p| p.replicas.len().saturating_sub(p.isr.len())).sum(),
        offline_partitions: parts().filter(|p| p.leader.is_none()).count(),
        end_offsets: parts().filter_map(|p| p.end_offset).sum(),
        groups: groups.len(),
        lag: lags.values().map(|l| l.lag).sum(),
        bytes_in_per_sec,
        bytes_out_per_sec,
    })
}

/// A cluster that does not answer leaves a gap, not a zero.
pub fn spawn(shared: crate::state::Shared) {
    tokio::spawn(async move {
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
            futures_util::future::join_all(names.iter().map(async |c| {
                if let (Some(s), Ok(h)) = (tokio::time::timeout(every.max(Duration::from_secs(10)), sample(&state, c)).await.ok().flatten(), state.history(c)) {
                    h.push(s);
                }
            }))
            .await;
            drop(state);
            tokio::time::sleep_until(started + every).await;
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
}
