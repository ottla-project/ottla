//! Short-lived cache for the cluster-wide listings every page asks for.

use std::future::Future;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::sync::mpsc::Sender;
use tokio::time::Instant;

use std::collections::{BTreeMap, HashMap};

use crate::admin::*;
use crate::model::*;
use crate::{KafkaBackend, Result};

/// Lag of every group costs a request round per group, so it is kept longer than the listings.
const LAG_TTL: Duration = Duration::from_secs(15);
/// This one reads records. It holds times, not ages, so ages keep growing between reads.
const SHARE_LAG_TIMES_TTL: Duration = Duration::from_secs(60);

struct Ttl<T>(Mutex<Option<(Instant, T)>>);

impl<T: Clone> Ttl<T> {
    fn new() -> Self {
        Self(Mutex::new(None))
    }

    /// Holding the lock across the fetch makes concurrent callers share one request.
    async fn get<F: Future<Output = Result<T>>>(&self, ttl: Duration, fetch: impl FnOnce() -> F) -> Result<T> {
        let mut slot = self.0.lock().await;
        if let Some((at, v)) = &*slot
            && at.elapsed() < ttl
        {
            return Ok(v.clone());
        }
        let v = fetch().await?;
        *slot = Some((Instant::now(), v.clone()));
        Ok(v)
    }

    async fn clear(&self) {
        *self.0.lock().await = None;
    }
}

/// Caches listings shared by all users; per-resource reads pass through.
pub struct Cached<B> {
    inner: B,
    ttl: Duration,
    cluster: Ttl<Cluster>,
    topic_names: Ttl<Vec<String>>,
    groups: Ttl<Vec<Group>>,
    group_lags: Ttl<HashMap<String, GroupLag>>,
    share_lag_times: Ttl<HashMap<String, ShareLagTimes>>,
    /// Topics deleted a moment ago: the broker still lists them until its own cleanup is through.
    deleted: std::sync::Mutex<Vec<(Instant, String)>>,
}

/// How long a deleted topic is kept out of the listing.
const DELETED_TTL: Duration = Duration::from_secs(10);

impl<B: KafkaBackend> Cached<B> {
    pub fn new(inner: B, ttl: Duration) -> Self {
        Self { inner, ttl, cluster: Ttl::new(), topic_names: Ttl::new(), groups: Ttl::new(), group_lags: Ttl::new(), share_lag_times: Ttl::new(), deleted: Default::default() }
    }
}

#[async_trait::async_trait]
impl<B: KafkaBackend> KafkaBackend for Cached<B> {
    async fn cluster(&self) -> Result<Cluster> {
        self.cluster.get(self.ttl, || self.inner.cluster()).await
    }

    async fn topic_names(&self) -> Result<Vec<String>> {
        let mut names = self.topic_names.get(self.ttl, || self.inner.topic_names()).await?;
        let mut deleted = self.deleted.lock().unwrap_or_else(|e| e.into_inner());
        deleted.retain(|(at, _)| at.elapsed() < DELETED_TTL);
        names.retain(|n| !deleted.iter().any(|(_, d)| d == n));
        Ok(names)
    }

    async fn topics(&self, names: &[String]) -> Result<Vec<Topic>> {
        self.inner.topics(names).await
    }

    async fn groups(&self) -> Result<Vec<Group>> {
        self.groups.get(self.ttl, || self.inner.groups()).await
    }

    async fn group(&self, id: &str) -> Result<GroupDetail> {
        self.inner.group(id).await
    }

    async fn messages(&self, topic: &str, query: MessageQuery, tx: Sender<MessageEvent>) -> Result<()> {
        self.inner.messages(topic, query, tx).await
    }

    async fn message(&self, topic: &str, partition: i32, offset: i64, decode: &Decoders) -> Result<Message> {
        self.inner.message(topic, partition, offset, decode).await
    }

    async fn produce(&self, topic: &str, record: ProduceRecord) -> Result<Produced> {
        self.inner.produce(topic, record).await
    }
}

/// Changes pass through and drop the listings they make stale.
#[async_trait::async_trait]
impl<B: KafkaBackend> Admin for Cached<B> {
    async fn reassign_all(&self, moves: Vec<Move>) -> Result<()> {
        self.inner.reassign_all(moves).await
    }

    async fn move_replica(&self, broker: i32, topic: &str, partition: i32, dir: &str) -> Result<()> {
        self.inner.move_replica(broker, topic, partition, dir).await
    }

    async fn producers(&self, topic: &str) -> Result<Vec<ActiveProducer>> {
        self.inner.producers(topic).await
    }

    async fn quorum(&self) -> Result<Quorum> {
        self.inner.quorum().await
    }

    async fn features(&self) -> Result<Vec<Feature>> {
        self.inner.features().await
    }

    async fn create_topic(&self, topic: NewTopic) -> Result<()> {
        let name = topic.name.clone();
        let r = self.inner.create_topic(topic).await;
        self.deleted.lock().unwrap_or_else(|e| e.into_inner()).retain(|(_, d)| *d != name);
        self.topic_names.clear().await;
        r
    }

    async fn delete_topic(&self, name: &str) -> Result<()> {
        let r = self.inner.delete_topic(name).await;
        if r.is_ok() {
            self.deleted.lock().unwrap_or_else(|e| e.into_inner()).push((Instant::now(), name.to_string()));
        }
        self.topic_names.clear().await;
        r
    }

    async fn add_partitions(&self, topic: &str, total: i32) -> Result<()> {
        self.inner.add_partitions(topic, total).await
    }

    async fn delete_records(&self, topic: &str, before: BTreeMap<i32, i64>) -> Result<()> {
        self.inner.delete_records(topic, before).await
    }

    async fn client_metrics(&self) -> Result<Vec<String>> {
        self.inner.client_metrics().await
    }

    async fn configs(&self, target: &ConfigTarget) -> Result<Vec<ConfigEntry>> {
        self.inner.configs(target).await
    }

    async fn alter_configs(&self, target: &ConfigTarget, changes: BTreeMap<String, Option<String>>) -> Result<()> {
        self.inner.alter_configs(target, changes).await
    }

    async fn log_dirs(&self) -> Result<Vec<LogDir>> {
        self.inner.log_dirs().await
    }

    async fn reassignments(&self) -> Result<Vec<Reassignment>> {
        self.inner.reassignments().await
    }

    async fn reassign(&self, topic: &str, partition: i32, replicas: Option<Vec<i32>>) -> Result<()> {
        self.inner.reassign(topic, partition, replicas).await
    }

    async fn elect_preferred_leader(&self, topic: &str, partition: i32) -> Result<()> {
        self.inner.elect_preferred_leader(topic, partition).await
    }

    async fn reset_offsets(&self, group: &str, topic: &str, partitions: &[i32], to: ResetTo, dry_run: bool) -> Result<BTreeMap<i32, i64>> {
        let r = self.inner.reset_offsets(group, topic, partitions, to, dry_run).await;
        self.group_lags.clear().await;
        self.share_lag_times.clear().await;
        r
    }

    async fn delete_group_offsets(&self, group: &str, topic: &str) -> Result<()> {
        let r = self.inner.delete_group_offsets(group, topic).await;
        self.group_lags.clear().await;
        self.share_lag_times.clear().await;
        r
    }

    async fn delete_group(&self, id: &str) -> Result<()> {
        let r = self.inner.delete_group(id).await;
        self.groups.clear().await;
        self.group_lags.clear().await;
        self.share_lag_times.clear().await;
        r
    }

    async fn group_lags(&self) -> Result<HashMap<String, GroupLag>> {
        self.group_lags.get(LAG_TTL, || self.inner.group_lags()).await
    }

    async fn share_lag_times(&self) -> Result<HashMap<String, ShareLagTimes>> {
        self.share_lag_times.get(SHARE_LAG_TIMES_TTL, || self.inner.share_lag_times()).await
    }

    async fn acls(&self) -> Result<Vec<Acl>> {
        self.inner.acls().await
    }

    async fn create_acl(&self, acl: Acl) -> Result<()> {
        self.inner.create_acl(acl).await
    }

    async fn delete_acl(&self, acl: Acl) -> Result<usize> {
        self.inner.delete_acl(acl).await
    }

    async fn scram_users(&self) -> Result<Vec<ScramUser>> {
        self.inner.scram_users().await
    }

    async fn upsert_scram(&self, user: &str, mechanism: &str, password: &str, iterations: i32) -> Result<()> {
        self.inner.upsert_scram(user, mechanism, password, iterations).await
    }

    async fn delete_scram(&self, user: &str, mechanism: &str) -> Result<()> {
        self.inner.delete_scram(user, mechanism).await
    }

    async fn quotas(&self) -> Result<Vec<Quota>> {
        self.inner.quotas().await
    }

    async fn transactions(&self) -> Result<Vec<Transaction>> {
        self.inner.transactions().await
    }

    async fn transaction(&self, id: &str) -> Result<TransactionDetail> {
        self.inner.transaction(id).await
    }

    async fn alter_quota(&self, change: QuotaChange) -> Result<()> {
        self.inner.alter_quota(change).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn refetches_only_after_ttl() {
        let calls = AtomicUsize::new(0);
        let cell = Ttl::new();
        let ttl = Duration::from_secs(5);
        let fetch = || async { Ok(calls.fetch_add(1, Ordering::SeqCst)) };
        assert_eq!(cell.get(ttl, fetch).await.unwrap(), 0);
        assert_eq!(cell.get(ttl, fetch).await.unwrap(), 0);
        tokio::time::advance(Duration::from_secs(6)).await;
        assert_eq!(cell.get(ttl, fetch).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn failure_is_not_cached() {
        let cell: Ttl<u8> = Ttl::new();
        let ttl = Duration::from_secs(5);
        assert!(cell.get(ttl, || async { Err(crate::Error::NotFound("x".into())) }).await.is_err());
        assert_eq!(cell.get(ttl, || async { Ok(7) }).await.unwrap(), 7);
    }
}
