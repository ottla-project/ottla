//! Short-lived cache for the cluster-wide listings every page asks for.

use std::future::Future;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::sync::mpsc::Sender;
use tokio::time::Instant;

use crate::model::*;
use crate::{KafkaBackend, Result};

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
}

/// Caches listings shared by all users; per-resource reads pass through.
pub struct Cached<B> {
    inner: B,
    ttl: Duration,
    cluster: Ttl<Cluster>,
    topic_names: Ttl<Vec<String>>,
    groups: Ttl<Vec<Group>>,
}

impl<B: KafkaBackend> Cached<B> {
    pub fn new(inner: B, ttl: Duration) -> Self {
        Self { inner, ttl, cluster: Ttl::new(), topic_names: Ttl::new(), groups: Ttl::new() }
    }
}

#[async_trait::async_trait]
impl<B: KafkaBackend> KafkaBackend for Cached<B> {
    async fn cluster(&self) -> Result<Cluster> {
        self.cluster.get(self.ttl, || self.inner.cluster()).await
    }

    async fn topic_names(&self) -> Result<Vec<String>> {
        self.topic_names.get(self.ttl, || self.inner.topic_names()).await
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
