use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ottla_kafka::{Cached, KafkaBackend, KrafkaBackend};
use ottla_integr::connect::Connect;
use ottla_integr::ksql::Ksql;
use tokio::sync::OnceCell;

use crate::audit::Audit;
use crate::auth::Auth;
use crate::config::{ClusterConfig, Config};
use crate::error::ApiError;
use crate::masking::Masks;
use crate::rbac::Rbac;
use crate::registry::Registry;
use crate::stats::History;

/// How stale cluster-wide listings may be.
const METADATA_TTL: Duration = Duration::from_secs(5);

pub struct ClusterEntry {
    pub config: ClusterConfig,
    backend: OnceCell<Arc<dyn KafkaBackend>>,
    registry: Option<Arc<Registry>>,
    connects: Vec<(String, Arc<Connect>)>,
    ksql: Option<Arc<Ksql>>,
    history: History,
}

pub struct AppState {
    clusters: Vec<ClusterEntry>,
    index: HashMap<String, usize>,
    pub auth: Auth,
    pub rbac: Rbac,
    pub audit: Audit,
    /// Zero turns the stats scheduler off.
    pub stats_interval: Duration,
    /// What the Settings page shows, minus the clusters.
    pub settings: serde_json::Value,
}

impl AppState {
    pub fn new(cfg: Config) -> anyhow::Result<Self> {
        let settings = crate::api::settings::global(&cfg);
        let index = cfg.clusters.iter().enumerate().map(|(i, c)| (c.name.clone(), i)).collect();
        let clusters = cfg.clusters.into_iter().map(|config| ClusterEntry {
            registry: config.schema_registry.as_ref().map(|e| Arc::new(Registry::new(e))),
            connects: config.connect.iter().map(|c| (c.name.clone(), Arc::new(Connect::new(&c.endpoint)))).collect(),
            ksql: config.ksql.as_ref().map(|e| Arc::new(Ksql::new(e))),
            config,
            backend: OnceCell::new(),
            history: History::default(),
        }).collect();
        Ok(Self { clusters, index, auth: Auth::new(cfg.auth)?, rbac: Rbac::new(cfg.roles), audit: Audit::new(cfg.audit), stats_interval: Duration::from_secs(cfg.stats.interval_secs), settings })
    }

    pub fn configs(&self) -> impl Iterator<Item = &ClusterConfig> {
        self.clusters.iter().map(|c| &c.config)
    }

    /// No masks for an unknown cluster: its reads fail anyway.
    pub fn masks(&self, cluster: &str, topic: &str) -> Masks {
        self.index.get(cluster).map_or_else(Masks::default, |i| Masks::for_topic(&self.clusters[*i].config.masking, topic))
    }

    fn entry(&self, name: &str) -> Result<&ClusterEntry, ApiError> {
        self.index.get(name).map(|i| &self.clusters[*i]).ok_or_else(|| ApiError::not_found(format!("cluster {name}")))
    }

    pub fn registry(&self, cluster: &str) -> Result<Arc<Registry>, ApiError> {
        self.entry(cluster)?.registry.clone().ok_or_else(|| ApiError::not_found(format!("schema registry of cluster {cluster}")))
    }

    pub fn history(&self, cluster: &str) -> Result<&History, ApiError> {
        Ok(&self.entry(cluster)?.history)
    }

    pub fn connects(&self, cluster: &str) -> Result<&[(String, Arc<Connect>)], ApiError> {
        Ok(&self.entry(cluster)?.connects)
    }

    pub fn connect(&self, cluster: &str, name: &str) -> Result<Arc<Connect>, ApiError> {
        let found = self.connects(cluster)?.iter().find(|(n, _)| n == name);
        found.map(|(_, c)| c.clone()).ok_or_else(|| ApiError::not_found(format!("connect cluster {name}")))
    }

    pub fn ksql(&self, cluster: &str) -> Result<Arc<Ksql>, ApiError> {
        self.entry(cluster)?.ksql.clone().ok_or_else(|| ApiError::not_found(format!("ksqlDB of cluster {cluster}")))
    }

    /// Connects on first use; a failed connect is retried on the next call.
    pub async fn backend(&self, name: &str) -> Result<Arc<dyn KafkaBackend>, ApiError> {
        let entry = self.entry(name)?;
        let backend = entry
            .backend
            .get_or_try_init(|| async {
                let b = KrafkaBackend::connect(&entry.config.bootstrap, &entry.config.security).await?.throttled(entry.config.message_bytes_per_sec);
                Ok::<_, ottla_kafka::Error>(Arc::new(Cached::new(b, METADATA_TTL)) as Arc<dyn KafkaBackend>)
            })
            .await?;
        Ok(backend.clone())
    }
}
