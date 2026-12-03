//! The audit trail: who tried what, and whether it was allowed.

use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use ottla_kafka::model::ProduceRecord;
use tokio::sync::mpsc;

use crate::config::AuditConfig;
use crate::state::AppState;

/// Records waiting for the topic; beyond this they are dropped rather than slow requests down.
const BACKLOG: usize = 1024;

pub struct Audit {
    console: bool,
    /// Cluster and topic of the sink.
    sink: Option<(String, String)>,
    tx: OnceLock<mpsc::Sender<String>>,
}

impl Audit {
    pub fn new(cfg: AuditConfig) -> Self {
        Self { console: cfg.console.unwrap_or(true), sink: cfg.cluster.zip(cfg.topic), tx: OnceLock::new() }
    }

    pub fn record(&self, user: &str, cluster: &str, resource: &str, action: &str, name: &str, allowed: bool) {
        if self.console {
            tracing::info!(target: "audit", user, cluster, resource, action, name, allowed);
        }
        if let Some(tx) = self.tx.get() {
            let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
            let line = serde_json::json!({ "ts": ts, "user": user, "cluster": cluster, "resource": resource, "action": action, "name": name, "allowed": allowed });
            if tx.try_send(line.to_string()).is_err() {
                tracing::warn!(target: "audit", "audit topic backlog full; record dropped");
            }
        }
    }
}

/// Starts the writer for the topic sink, if one is configured. Records are keyed by user.
/// The writer ends with the state it belongs to, which it must not keep alive itself.
pub fn spawn(state: &Arc<AppState>) {
    let Some((cluster, topic)) = state.audit.sink.clone() else { return };
    let (tx, mut rx) = mpsc::channel::<String>(BACKLOG);
    let _ = state.audit.tx.set(tx);
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            let Some(state) = state.upgrade() else { return };
            let key = serde_json::from_str::<serde_json::Value>(&line).ok().and_then(|v| Some(v.get("user")?.as_str()?.as_bytes().to_vec()));
            let record = ProduceRecord { key, value: Some(line.into_bytes()), ..Default::default() };
            let sent = async { state.backend(&cluster).await.map_err(|_| "cluster unavailable".to_string())?.produce(&topic, record).await.map_err(|e| e.to_string()) };
            if let Err(e) = sent.await {
                tracing::warn!(target: "audit", "audit topic {cluster}/{topic}: {e}");
            }
        }
    });
}
