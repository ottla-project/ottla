//! Kafka access behind [`KafkaBackend`], so the client library stays swappable.

mod cache;
mod krafka_backend;
pub mod model;

pub use cache::Cached;
pub use krafka_backend::KrafkaBackend;
use model::*;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0} not found")]
    NotFound(String),
    #[error(transparent)]
    Kafka(#[from] krafka::KrafkaError),
}

pub type Result<T> = std::result::Result<T, Error>;

#[async_trait::async_trait]
pub trait KafkaBackend: Send + Sync {
    async fn cluster(&self) -> Result<Cluster>;
    async fn topic_names(&self) -> Result<Vec<String>>;
    /// Unknown names are skipped.
    async fn topics(&self, names: &[String]) -> Result<Vec<Topic>>;
    async fn groups(&self) -> Result<Vec<Group>>;
    async fn group(&self, id: &str) -> Result<GroupDetail>;
    /// Newest first, at most `limit` per partition.
    async fn latest_messages(
        &self,
        topic: &str,
        partition: Option<i32>,
        limit: usize,
    ) -> Result<Vec<Message>>;
}
