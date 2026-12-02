//! HTTP clients for the services around a cluster: Schema Registry, Kafka Connect, ksqlDB.

mod http;
pub mod schema_registry;

pub use http::{Endpoint, Error, Result};
