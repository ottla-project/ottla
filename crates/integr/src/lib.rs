//! HTTP clients for the services around a cluster: Schema Registry, Kafka Connect, ksqlDB, Cruise Control.

pub mod bsr;
pub mod connect;
pub mod cruise;
pub mod glue;
mod http;
pub mod ksql;
pub mod schema_registry;

pub use http::{Endpoint, Error, Result};
