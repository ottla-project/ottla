//! HTTP clients for the services around a cluster: Schema Registry, Kafka Connect, ksqlDB.

pub mod connect;
pub mod cruise;
mod http;
pub mod ksql;
pub mod schema_registry;

pub use http::{Endpoint, Error, Result};
