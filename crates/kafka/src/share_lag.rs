//! How old a share group's oldest unfinished record is: share groups commit no offsets, so the record at each
//! share-partition start offset (SPSO) has to be read for its timestamp.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use krafka::consumer::AutoOffsetReset;
use tokio::time::{Instant, timeout_at};

use crate::admin::ShareLagTimes;
use crate::emit::{self, Ranges};
use crate::krafka_backend::{KrafkaBackend, SharePartition};
use crate::{KafkaBackend, Result};

/// Groups described, then topics read, at once.
const CONCURRENCY: usize = 8;
/// For one topic of one group.
const READ_TIMEOUT: Duration = Duration::from_secs(2);
/// For all reads together, to answer within Prometheus' default scrape timeout of 10 s.
const TOTAL_TIMEOUT: Duration = Duration::from_secs(5);
/// One record per partition is wanted; a larger batch still arrives whole.
const FETCH_BYTES: i32 = 64 * 1024;

/// What to read per topic: the offsets from the first unfinished record to the end, for the partitions with lag.
/// `None` when a partition's lag is unknown, which leaves the topic's answer unknown too.
fn plan(parts: Vec<SharePartition>) -> BTreeMap<String, Option<Ranges>> {
    let mut topics: BTreeMap<String, Option<Ranges>> = BTreeMap::new();
    for p in parts {
        let unread = match (p.lag(), p.start, p.log_start, p.end) {
            (Some(0), ..) => Some(None),
            // Nothing in the log, so nothing to finish, wherever the group stands.
            (_, _, Some(first), Some(end)) if first >= end => Some(None),
            // Retention may have passed the SPSO.
            (Some(_), Some(start), Some(first), Some(end)) => Some(Some((start.max(first), end))),
            _ => None,
        };
        let topic = topics.entry(p.topic).or_insert_with(|| Some(Ranges::new()));
        match unread {
            Some(Some(range)) => {
                if let Some(ranges) = topic {
                    ranges.insert(p.partition, range);
                }
            }
            Some(None) => {}
            None => *topic = None,
        }
    }
    topics
}

/// The oldest of the timestamps read: `Some(None)` when no partition had a record left, `None` when one
/// could not be read or its record has no timestamp.
fn oldest(ranges: &Ranges, read: &HashMap<i32, Option<i64>>) -> Option<Option<i64>> {
    let times: Option<Vec<Option<i64>>> = ranges.keys().map(|p| read.get(p).copied().filter(|t| t.is_none_or(|t| t >= 0))).collect();
    Some(times?.into_iter().flatten().min())
}

impl KrafkaBackend {
    pub(crate) async fn read_share_lag_times(&self) -> Result<HashMap<String, ShareLagTimes>> {
        let groups = self.groups().await?.into_iter().filter(|g| g.group_type.as_deref() == Some("share"));
        let described = stream::iter(groups).map(async |g| Some((self.share_partitions(&g.id).await.ok()?, g.id)));
        let described: Vec<_> = described.buffer_unordered(CONCURRENCY).filter_map(async |g| g).collect().await;

        let mut out: HashMap<String, ShareLagTimes> = HashMap::new();
        let mut reads = vec![];
        for (parts, group) in described {
            for (topic, ranges) in plan(parts) {
                match ranges {
                    Some(r) if r.is_empty() => {
                        out.entry(group.clone()).or_default().insert(topic, None);
                    }
                    Some(r) => reads.push((group.clone(), topic, r)),
                    None => {}
                }
            }
        }
        let deadline = Instant::now() + TOTAL_TIMEOUT;
        let reads = stream::iter(reads).map(async |(group, topic, ranges)| {
            let by = deadline.min(Instant::now() + READ_TIMEOUT);
            let read = timeout_at(by, self.first_timestamps(&topic, ranges.clone())).await.ok()?.ok()?;
            Some((group, topic, oldest(&ranges, &read)?))
        });
        let reads: Vec<_> = reads.buffer_unordered(CONCURRENCY).filter_map(async |r| r).collect().await;
        for (group, topic, at) in reads {
            out.entry(group).or_default().insert(topic, at);
        }
        Ok(out)
    }

    /// The timestamp of the first record in each range, `None` where the range holds none (compaction and
    /// transaction markers leave gaps). Partitions that did not answer are left out.
    pub(crate) async fn first_timestamps(&self, topic: &str, ranges: Ranges) -> Result<HashMap<i32, Option<i64>>> {
        // Earliest: should retention overtake the read, the first record left is the one wanted.
        let consumer = self.kafka.consumer_without_group().auto_offset_reset(AutoOffsetReset::Earliest).max_partition_fetch_bytes(FETCH_BYTES).build().await?;
        let result = emit::first_timestamps(&consumer, topic, ranges).await;
        consumer.close().await?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(partition: i32, start: Option<i64>, lag: Option<i64>, log: (i64, i64)) -> SharePartition {
        SharePartition { topic: "t".into(), partition, answered: true, start, broker_lag: lag, log_start: Some(log.0), end: Some(log.1) }
    }

    fn planned(parts: Vec<SharePartition>) -> Option<Ranges> {
        plan(parts).remove("t").unwrap()
    }

    #[test]
    fn plans_only_the_partitions_with_lag() {
        assert_eq!(planned(vec![part(0, Some(9), Some(0), (0, 9)), part(1, Some(4), Some(3), (0, 9))]), Some([(1, (4, 9))].into()));
        assert_eq!(planned(vec![part(0, Some(9), None, (0, 9))]), Some(Ranges::new()), "without the broker's lag, end - start");
        assert_eq!(planned(vec![part(0, Some(2), Some(7), (5, 9))]), Some([(0, (5, 9))].into()), "retention passed the SPSO");
        assert_eq!(planned(vec![part(0, None, None, (9, 9))]), Some(Ranges::new()), "an empty log leaves nothing to finish");
    }

    #[test]
    fn one_unknown_partition_leaves_the_topic_unknown() {
        let lagging = || part(0, Some(4), Some(3), (0, 9));
        assert_eq!(planned(vec![lagging(), part(1, None, None, (0, 9))]), None, "never read");
        assert_eq!(planned(vec![SharePartition { end: None, ..part(1, Some(4), None, (0, 9)) }, lagging()]), None, "no end offset");
    }

    #[test]
    fn takes_the_oldest_and_never_hides_an_unreadable_one() {
        let ranges: Ranges = [(0, (0, 9)), (1, (0, 9))].into();
        assert_eq!(oldest(&ranges, &[(0, Some(50)), (1, Some(40))].into()), Some(Some(40)));
        assert_eq!(oldest(&ranges, &[(0, Some(50)), (1, None)].into()), Some(Some(50)));
        assert_eq!(oldest(&ranges, &[(0, None), (1, None)].into()), Some(None));
        assert_eq!(oldest(&ranges, &[(0, Some(50))].into()), None, "no answer");
        assert_eq!(oldest(&ranges, &[(0, Some(50)), (1, Some(-1))].into()), None, "no timestamp");
    }
}
