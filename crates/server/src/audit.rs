//! The audit trail: who tried what, and whether it was allowed.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ottla_kafka::model::ProduceRecord;
use serde::Serialize;
use tokio::sync::mpsc;

use crate::config::AuditConfig;
use crate::state::AppState;

/// Records waiting for a sink; beyond this they are dropped rather than slow requests down.
const BACKLOG: usize = 1024;

/// Records kept in memory for the audit page.
const KEEP: usize = 5000;

/// Of those, refused sign-ins: anyone can cause them, and they must not push the rest out.
const KEEP_REFUSED_SIGN_INS: usize = 500;

/// Characters kept of a user or resource name.
const NAME: usize = 256;

fn clip(s: &str) -> String {
    s.chars().take(NAME).collect()
}

fn refused_sign_in(e: &Entry) -> bool {
    e.resource == "Session" && !e.allowed
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[schemars(rename = "AuditEntry")]
pub struct Entry {
    /// Epoch milliseconds.
    pub ts: u64,
    pub user: String,
    /// Empty for what is not about one cluster, such as signing in.
    pub cluster: String,
    pub resource: String,
    pub action: String,
    pub name: String,
    pub allowed: bool,
}

pub struct Audit {
    console: bool,
    /// Cluster and topic of the sink.
    sink: Option<(String, String)>,
    webhook: Option<String>,
    tx: OnceLock<mpsc::Sender<String>>,
    hook: OnceLock<mpsc::Sender<String>>,
    recent: Mutex<VecDeque<Entry>>,
}

impl Audit {
    pub fn new(cfg: AuditConfig) -> Self {
        Self { console: cfg.console.unwrap_or(true), sink: cfg.cluster.zip(cfg.topic), webhook: cfg.webhook, tx: OnceLock::new(), hook: OnceLock::new(), recent: Mutex::default() }
    }

    pub fn record(&self, user: &str, cluster: &str, resource: &str, action: &str, name: &str, allowed: bool) {
        if self.console {
            tracing::info!(target: "audit", user, cluster, resource, action, name, allowed);
        }
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
        let entry = Entry { ts, user: clip(user), cluster: cluster.into(), resource: resource.into(), action: action.into(), name: clip(name), allowed };
        for (sink, tx) in [("topic", self.tx.get()), ("webhook", self.hook.get())] {
            if tx.is_some_and(|tx| tx.try_send(serde_json::to_string(&entry).unwrap_or_default()).is_err()) {
                tracing::warn!(target: "audit", "audit {sink} backlog full; record dropped");
            }
        }
        let mut recent = self.recent.lock().unwrap_or_else(|e| e.into_inner());
        let crowded = refused_sign_in(&entry) && recent.iter().filter(|e| refused_sign_in(e)).count() >= KEEP_REFUSED_SIGN_INS;
        match recent.iter().position(refused_sign_in).filter(|_| crowded) {
            Some(oldest) => drop(recent.remove(oldest)),
            None if recent.len() == KEEP => drop(recent.pop_front()),
            None => {}
        }
        recent.push_back(entry);
    }

    /// Newest first.
    pub fn recent(&self) -> Vec<Entry> {
        self.recent.lock().unwrap_or_else(|e| e.into_inner()).iter().rev().cloned().collect()
    }

    /// Takes over what the one before remembered, across a configuration change.
    pub fn adopt(&self, old: &Audit) {
        *self.recent.lock().unwrap_or_else(|e| e.into_inner()) = old.recent.lock().unwrap_or_else(|e| e.into_inner()).clone();
    }
}

/// Starts the writers for the topic and the webhook, where configured. Topic records are keyed by user.
/// A writer ends with the state it belongs to, which it must not keep alive itself.
pub fn spawn(state: &Arc<AppState>) {
    if let Some(url) = state.audit.webhook.clone() {
        let (tx, mut rx) = mpsc::channel::<String>(BACKLOG);
        let _ = state.audit.hook.set(tx);
        tokio::spawn(async move {
            let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap_or_default();
            while let Some(line) = rx.recv().await {
                let sent = http.post(&url).header("content-type", "application/json").body(line).send().await.and_then(|r| r.error_for_status());
                if let Err(e) = sent {
                    tracing::warn!(target: "audit", "audit webhook: {e}");
                }
            }
        });
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_sign_ins_do_not_push_other_records_out() {
        let a = Audit::new(AuditConfig::default());
        a.record("amy", "prod", "Topic", "delete", "orders", true);
        for i in 0..KEEP * 2 {
            a.record(&format!("{i}{}", "x".repeat(1000)), "", "Session", "login", "", false);
        }
        let recent = a.recent();
        assert_eq!(recent.len(), KEEP_REFUSED_SIGN_INS + 1);
        assert!(recent.iter().any(|e| e.user == "amy") && recent[0].user.len() == NAME);
    }
}
