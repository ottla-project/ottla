use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use ottla_serde::wasm::Plugin;
use std::time::Duration;

use ottla_integr::connect::Connect;
use ottla_integr::ksql::Ksql;
use ottla_integr::schema_registry::SchemaRegistry;
use ottla_kafka::{Cached, KafkaBackend, KrafkaBackend};
use ottla_serde::protofile::{self, MessageDescriptor};
use tokio::sync::OnceCell;

use crate::audit::Audit;
use crate::auth::Auth;
use crate::config::{ClusterConfig, Config};
use crate::error::ApiError;
use crate::masking::Masks;
use crate::rbac::Rbac;
use crate::registry::Registry;
use crate::scrape::{ScrapeConfig, Scraped};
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
    scraped: Mutex<Scraped>,
    proto: Vec<ProtoRule>,
    wasm: Vec<(String, Arc<Plugin>)>,
}

/// Topic glob, key message, value message.
type ProtoRule = (String, Option<MessageDescriptor>, Option<MessageDescriptor>);

fn proto(c: &ClusterConfig) -> anyhow::Result<Vec<ProtoRule>> {
    let rule = |p: &crate::config::ProtobufConfig| {
        let pool = match (&p.bsr, p.files.is_empty()) {
            (None, false) => protofile::compile(&p.files, &p.include)?,
            (Some(bsr), true) => {
                let symbols: Vec<String> = p.key_message.iter().chain(&p.value_message).cloned().collect();
                // Asked once, when the configuration is loaded; on a thread of its own, since this is not async.
                let bsr = bsr.clone();
                let fetch = move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| e.to_string())?
                        .block_on(ottla_integr::bsr::descriptors(&bsr, &symbols))
                        .map_err(|e| format!("{}: {e}", bsr.module))
                };
                protofile::pool(&std::thread::spawn(fetch).join().map_err(|_| "the request to the registry panicked".to_string())??)?
            }
            _ => return Err("give either files or bsr".to_string()),
        };
        let find = |name: &Option<String>| name.as_ref().map(|n| protofile::message(&pool, n)).transpose();
        Ok((p.topics.clone(), find(&p.key_message)?, find(&p.value_message)?))
    };
    c.protobuf.iter().map(|p| rule(p).map_err(|e: String| anyhow::anyhow!("cluster {}: protobuf for {}: {e}", c.name, p.topics))).collect()
}

fn wasm(c: &ClusterConfig) -> anyhow::Result<Vec<(String, Arc<Plugin>)>> {
    let load = |w: &crate::config::WasmConfig| Ok((w.topics.clone(), Arc::new(Plugin::load(&w.file).map_err(|e| anyhow::anyhow!("cluster {}: wasm for {}: {e}", c.name, w.topics))?)));
    c.wasm.iter().map(load).collect()
}

/// What the router holds: the state in effect, replaced whole when the configuration is edited.
/// Handlers take `State<Arc<AppState>>` and keep the one they started with.
#[derive(Clone)]
pub struct Shared(Arc<RwLock<Arc<AppState>>>);

impl Shared {
    pub fn new(state: AppState) -> Self {
        let state = Arc::new(state);
        crate::audit::spawn(&state);
        Self(Arc::new(RwLock::new(state)))
    }

    pub fn get(&self) -> Arc<AppState> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Puts `next` in effect; it keeps the sessions and the history of what it replaces.
    pub fn replace(&self, next: AppState) {
        let mut current = self.0.write().unwrap_or_else(|e| e.into_inner());
        next.adopt(&current);
        let next = Arc::new(next);
        crate::audit::spawn(&next);
        *current = next;
    }
}

impl axum::extract::FromRef<Shared> for Arc<AppState> {
    fn from_ref(s: &Shared) -> Self {
        s.get()
    }
}

/// One open live tail.
pub struct LiveRead {
    live: Arc<Mutex<HashMap<String, usize>>>,
    user: String,
}

impl Drop for LiveRead {
    fn drop(&mut self) {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = live.get_mut(&self.user) {
            *n = n.saturating_sub(1);
        }
    }
}

pub struct AppState {
    pub listen: String,
    pub allowed_hosts: Vec<String>,
    /// Empty at the root; otherwise `/prefix`.
    pub base_path: String,
    pub dynamic_config: bool,
    clusters: Vec<ClusterEntry>,
    index: HashMap<String, usize>,
    pub auth: Auth,
    pub rbac: Rbac,
    pub audit: Audit,
    pub alerts: crate::alerts::Alerts,
    pub requests: crate::api::requests::Store,
    /// Zero turns the stats scheduler off.
    pub stats_interval: Duration,
    pub push: crate::push::PushConfig,
    pub odd: Option<crate::odd::OddConfig>,
    pub message_index: Option<crate::msgindex::IndexConfig>,
    /// Whether MCP offers the tools that change things.
    pub mcp_write: bool,
    pub assistant: Option<crate::api::assistant::AssistantConfig>,
    /// Live tails one user may hold open at once; 0 means no limit.
    max_live_reads: usize,
    live: Arc<Mutex<HashMap<String, usize>>>,
    /// What the Settings page shows, minus the clusters.
    pub settings: crate::api::settings::Settings,
}

impl AppState {
    pub fn new(cfg: Config) -> anyhow::Result<Self> {
        let settings = crate::api::settings::global(&cfg);
        let index = cfg.clusters.iter().enumerate().map(|(i, c)| (c.name.clone(), i)).collect();
        let protos = cfg.clusters.iter().map(proto).collect::<anyhow::Result<Vec<_>>>()?;
        let plugins = cfg.clusters.iter().map(wasm).collect::<anyhow::Result<Vec<_>>>()?;
        let clusters = cfg
            .clusters
            .into_iter()
            .zip(protos)
            .zip(plugins)
            .map(|((config, proto), wasm)| ClusterEntry {
                proto,
                wasm,
                registry: config
                    .schema_registry
                    .as_ref()
                    .map(SchemaRegistry::from_config)
                    .or_else(|| config.glue_schema_registry.as_ref().map(SchemaRegistry::glue))
                    .map(|c| Arc::new(Registry::new(c))),
                connects: config.connect.iter().map(|c| (c.name.clone(), Arc::new(Connect::new(&c.endpoint)))).collect(),
                ksql: config.ksql.as_ref().map(|e| Arc::new(Ksql::new(e))),
                config,
                backend: OnceCell::new(),
                history: History::default(),
                scraped: Mutex::default(),
            })
            .collect();
        Ok(Self {
            listen: cfg.listen,
            allowed_hosts: cfg.allowed_hosts,
            base_path: cfg.base_path.unwrap_or_default(),
            dynamic_config: cfg.dynamic_config,
            clusters,
            index,
            auth: Auth::new(cfg.auth, cfg.mcp.oauth)?,
            rbac: Rbac::new(cfg.roles),
            audit: Audit::new(cfg.audit),
            alerts: crate::alerts::Alerts::new(cfg.alerts),
            requests: Default::default(),
            stats_interval: Duration::from_secs(cfg.stats.interval_secs),
            push: cfg.metrics,
            odd: cfg.odd,
            message_index: cfg.message_index,
            mcp_write: cfg.mcp.write,
            assistant: cfg.assistant,
            max_live_reads: cfg.max_live_reads,
            live: Arc::default(),
            settings,
        })
    }

    fn adopt(&self, old: &AppState) {
        self.auth.adopt(&old.auth);
        self.audit.adopt(&old.audit);
        self.alerts.adopt(&old.alerts);
        self.requests.adopt(&old.requests);
        for c in &self.clusters {
            if let Ok(before) = old.entry(&c.config.name) {
                c.history.adopt(&before.history);
            }
        }
    }

    /// Counts a live tail against the user's allowance until the guard is dropped.
    pub fn live_read(&self, user: &str) -> Result<LiveRead, String> {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let n = live.entry(user.to_string()).or_default();
        if self.max_live_reads > 0 && *n >= self.max_live_reads {
            return Err(format!("live tails open at once are limited to {}; stop one first", self.max_live_reads));
        }
        *n += 1;
        Ok(LiveRead { live: self.live.clone(), user: user.to_string() })
    }

    /// What the catalog says about a topic.
    pub fn catalog(&self, cluster: &str, topic: &str) -> Option<&crate::config::CatalogConfig> {
        self.entry(cluster).ok()?.config.catalog.iter().find(|e| crate::rbac::glob(&e.topics, topic))
    }

    pub fn read_only(&self, cluster: &str) -> bool {
        self.entry(cluster).is_ok_and(|c| c.config.read_only)
    }

    pub fn configs(&self) -> impl Iterator<Item = &ClusterConfig> {
        self.clusters.iter().map(|c| &c.config)
    }

    /// Whether any masking rule covers the cluster's topics.
    pub fn masked(&self, cluster: &str) -> bool {
        self.entry(cluster).is_ok_and(|c| !c.config.masking.is_empty())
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

    /// The configured message type of a topic's keys or values.
    pub fn proto(&self, cluster: &str, topic: &str, key: bool) -> Result<MessageDescriptor, ApiError> {
        let rule = self.entry(cluster)?.proto.iter().find(|(glob, ..)| crate::rbac::glob(glob, topic));
        let found = rule.and_then(|(_, k, v)| if key { k.clone() } else { v.clone() });
        found.ok_or_else(|| ApiError::bad_request(format!("no protobuf {} message is configured for topic {topic}", if key { "key" } else { "value" })))
    }

    /// The plugin configured for a topic.
    pub fn wasm(&self, cluster: &str, topic: &str) -> Result<Arc<Plugin>, ApiError> {
        let found = self.entry(cluster)?.wasm.iter().find(|(glob, _)| crate::rbac::glob(glob, topic));
        found.map(|(_, p)| p.clone()).ok_or_else(|| ApiError::bad_request(format!("no wasm plugin is configured for topic {topic}")))
    }

    pub fn history(&self, cluster: &str) -> Result<&History, ApiError> {
        Ok(&self.entry(cluster)?.history)
    }

    /// The cluster's scrape settings and where its results go; `None` when it is not scraped.
    pub fn scrape(&self, cluster: &str) -> Result<Option<(&ScrapeConfig, &Mutex<Scraped>)>, ApiError> {
        let e = self.entry(cluster)?;
        Ok(e.config.metrics.as_ref().map(|c| (c, &e.scraped)))
    }

    /// What the brokers answered to the last scrape.
    pub fn scraped(&self, cluster: &str) -> Scraped {
        self.entry(cluster).map(|e| e.scraped.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap_or_default()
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
