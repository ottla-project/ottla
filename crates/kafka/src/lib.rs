//! Kafka access behind [`KafkaBackend`], so the client library stays swappable.

pub mod admin;
mod cache;
mod cloud;
mod emit;
mod krafka_backend;
pub mod model;
pub mod security;
mod share_lag;
mod streams;

pub use cache::Cached;
pub use emit::heavy;
pub use krafka_backend::KrafkaBackend;
use model::*;
pub use security::Security;
use tokio::sync::mpsc::Sender;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0} not found")]
    NotFound(String),
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Kafka(#[from] krafka::KrafkaError),
}

pub type Result<T> = std::result::Result<T, Error>;

#[async_trait::async_trait]
pub trait KafkaBackend: admin::Admin {
    async fn cluster(&self) -> Result<Cluster>;
    async fn topic_names(&self) -> Result<Vec<String>>;
    /// Unknown names are skipped.
    async fn topics(&self, names: &[String]) -> Result<Vec<Topic>>;
    async fn groups(&self) -> Result<Vec<Group>>;
    async fn group(&self, id: &str) -> Result<GroupDetail>;
    /// Streams the query's records into `tx`, ending a bounded read with [`MessageEvent::Done`].
    /// Stops as soon as the receiver is dropped.
    async fn messages(&self, topic: &str, query: MessageQuery, tx: Sender<MessageEvent>) -> Result<()>;
    /// One record, untruncated.
    async fn message(&self, topic: &str, partition: i32, offset: i64, decode: &Decoders) -> Result<Message>;
    async fn produce(&self, topic: &str, record: ProduceRecord) -> Result<Produced>;
}
