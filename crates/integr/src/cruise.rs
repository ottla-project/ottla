//! Cruise Control's REST API: what it would move to balance a cluster, and telling it to.

use std::time::Duration;

use reqwest::Method;
use serde_json::Value;

use crate::{Endpoint, Error, Result};

/// How long a call waits for Cruise Control to finish computing.
const PATIENCE: Duration = Duration::from_secs(90);

pub struct CruiseControl {
    client: reqwest::Client,
    endpoint: Endpoint,
    pause: Duration,
}

impl CruiseControl {
    pub fn new(endpoint: &Endpoint) -> Self {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default();
        Self { client, endpoint: Endpoint { url: endpoint.url.trim_end_matches('/').to_string(), ..endpoint.clone() }, pause: Duration::from_secs(1) }
    }

    /// One endpoint under `/kafkacruisecontrol`. A long computation answers 202 with a task id first; the
    /// same request is repeated with that id until the result is there.
    async fn call(&self, method: Method, endpoint: &str, query: &[(&str, String)]) -> Result<Value> {
        let started = std::time::Instant::now();
        let mut task: Option<String> = None;
        loop {
            let mut req = self.client.request(method.clone(), format!("{}/kafkacruisecontrol/{endpoint}", self.endpoint.url)).query(&[("json", "true")]).query(query);
            if let Some(user) = &self.endpoint.username {
                req = req.basic_auth(user, self.endpoint.password.as_ref());
            }
            if let Some(id) = &task {
                req = req.header("User-Task-ID", id);
            }
            let res = req.send().await.map_err(|e| Error::Transport(format!("{}: {e}", self.endpoint.url)))?;
            let status = res.status();
            let id = res.headers().get("User-Task-ID").and_then(|v| v.to_str().ok()).map(str::to_string);
            let text = res.text().await.map_err(|e| Error::Transport(e.to_string()))?;
            let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if status.as_u16() == 202 {
                if started.elapsed() > PATIENCE {
                    return Err(Error::Transport("Cruise Control is still computing; try again in a moment".into()));
                }
                task = id.or(task);
                tokio::time::sleep(self.pause).await;
            } else if status.is_success() {
                return Ok(body);
            } else {
                let message = body["errorMessage"].as_str().map(str::to_string).unwrap_or_else(|| if text.is_empty() || text.trim_start().starts_with('<') { status.to_string() } else { text });
                return Err(Error::Status { status: status.as_u16(), message });
            }
        }
    }

    /// Monitor, executor, analyzer and anomaly detector.
    pub async fn state(&self) -> Result<Value> {
        self.call(Method::GET, "state", &[]).await
    }

    /// The moves a rebalance would make; `dry_run = false` starts making them.
    pub async fn rebalance(&self, dry_run: bool, goals: &[String]) -> Result<Value> {
        let mut query = vec![("dryrun", dry_run.to_string())];
        if !goals.is_empty() {
            query.push(("goals", goals.join(",")));
        }
        self.call(Method::POST, "rebalance", &query).await
    }

    pub async fn stop(&self) -> Result<Value> {
        self.call(Method::POST, "stop_proposal_execution", &[]).await
    }

    /// Recent requests and how far they are.
    pub async fn tasks(&self) -> Result<Value> {
        self.call(Method::GET, "user_tasks", &[]).await
    }

    /// For tests: do not wait a second between polls.
    pub fn impatient(mut self) -> Self {
        self.pause = Duration::from_millis(5);
        self
    }
}
