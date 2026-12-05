//! Kafka Connect REST API.

use reqwest::Method;
use serde_json::{Value, json};

use crate::http::{Http, seg};
use crate::{Endpoint, Result};

const JSON: &str = "application/json";

pub struct Connect(Http);

impl Connect {
    pub fn new(endpoint: &Endpoint) -> Self {
        Self(Http::new(endpoint))
    }

    async fn get(&self, path: &str) -> Result<Value> {
        self.0.json(Method::GET, path, None, JSON).await
    }

    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Result<()> {
        self.0.text(method, path, body, JSON).await.map(drop)
    }

    /// Name to `{info, status}`.
    pub async fn connectors(&self) -> Result<Value> {
        self.get("/connectors?expand=info&expand=status").await
    }

    /// `{info, status, topics}`
    pub async fn connector(&self, name: &str) -> Result<Value> {
        let base = format!("/connectors/{}", seg(name));
        let (info, status) = (self.get(&base).await?, self.get(&format!("{base}/status")).await?);
        Ok(json!({ "info": info, "status": status, "topics": self.active_topics(name).await }))
    }

    /// The topics a connector has used; none from older workers, which have no such endpoint.
    pub async fn active_topics(&self, name: &str) -> Vec<String> {
        let topics = self.get(&format!("/connectors/{}/topics", seg(name))).await.ok().and_then(|t| t.get(name)?.get("topics").cloned());
        topics.and_then(|t| serde_json::from_value(t).ok()).unwrap_or_default()
    }

    pub async fn config(&self, name: &str) -> Result<Value> {
        self.get(&format!("/connectors/{}/config", seg(name))).await
    }

    pub async fn plugins(&self) -> Result<Value> {
        self.get("/connector-plugins").await
    }

    /// The worker's verdict on a config: `{error_count, configs: [{value: {name, errors}}]}`.
    pub async fn validate(&self, class: &str, config: &Value) -> Result<Value> {
        self.0.json(Method::PUT, &format!("/connector-plugins/{}/config/validate", seg(class)), Some(config), JSON).await
    }

    pub async fn create(&self, name: &str, config: &Value) -> Result<()> {
        self.call(Method::POST, "/connectors", Some(&json!({ "name": name, "config": config }))).await
    }

    pub async fn set_config(&self, name: &str, config: &Value) -> Result<()> {
        self.call(Method::PUT, &format!("/connectors/{}/config", seg(name)), Some(config)).await
    }

    pub async fn delete(&self, name: &str) -> Result<()> {
        self.call(Method::DELETE, &format!("/connectors/{}", seg(name)), None).await
    }

    /// `pause`, `resume`, `stop`, or `restart` (which also restarts the tasks).
    pub async fn act(&self, name: &str, action: &str) -> Result<()> {
        let base = format!("/connectors/{}", seg(name));
        match action {
            "pause" | "resume" | "stop" => self.call(Method::PUT, &format!("{base}/{action}"), None).await,
            "restart" => self.call(Method::POST, &format!("{base}/restart?includeTasks=true"), None).await,
            "restart-failed" => self.call(Method::POST, &format!("{base}/restart?includeTasks=true&onlyFailed=true"), None).await,
            other => Err(crate::Error::Status { status: 400, message: format!("unknown action {other}") }),
        }
    }

    /// `{offsets: [{partition, offset}]}`; workers before 3.5 have no such endpoint.
    pub async fn offsets(&self, name: &str) -> Result<Value> {
        self.get(&format!("/connectors/{}/offsets", seg(name))).await
    }

    /// The worker only takes this while the connector is stopped (3.6 and later).
    pub async fn reset_offsets(&self, name: &str) -> Result<()> {
        self.call(Method::DELETE, &format!("/connectors/{}/offsets", seg(name)), None).await
    }

    pub async fn restart_task(&self, name: &str, task: i32) -> Result<()> {
        self.call(Method::POST, &format!("/connectors/{}/tasks/{task}/restart", seg(name)), None).await
    }
}
