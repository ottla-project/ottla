use std::time::Duration;

use reqwest::Method;
use serde::Deserialize;
use serde::de::DeserializeOwned;

#[derive(Debug, Clone, Deserialize)]
pub struct Endpoint {
    pub url: String,
    /// Basic auth.
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The service answered with an error status; the message is its own.
    #[error("{message}")]
    Status { status: u16, message: String },
    #[error("{0}")]
    Transport(String),
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) struct Http {
    client: reqwest::Client,
    endpoint: Endpoint,
}

/// Percent-encodes one path segment.
pub(crate) fn seg(s: &str) -> String {
    s.bytes().fold(String::new(), |mut out, b| {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
        out
    })
}

/// An error page, as a proxy or a service that is still starting sends; its markup says less than the status.
fn is_html(body: &str) -> bool {
    body.trim_start().starts_with('<')
}

impl Http {
    pub fn new(endpoint: &Endpoint) -> Self {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default();
        Self { client, endpoint: Endpoint { url: endpoint.url.trim_end_matches('/').to_string(), ..endpoint.clone() } }
    }

    /// The response body, whatever its content type.
    pub async fn text(&self, method: Method, path: &str, body: Option<&serde_json::Value>, content_type: &str) -> Result<String> {
        let mut req = self.client.request(method, format!("{}{path}", self.endpoint.url));
        if let Some(user) = &self.endpoint.username {
            req = req.basic_auth(user, self.endpoint.password.as_ref());
        }
        if let Some(body) = body {
            req = req.header("content-type", content_type).body(body.to_string());
        }
        let res = req.send().await.map_err(|e| Error::Transport(format!("{}: {e}", self.endpoint.url)))?;
        let status = res.status();
        let text = res.text().await.map_err(|e| Error::Transport(e.to_string()))?;
        if status.is_success() {
            return Ok(text);
        }
        // Registry, Connect and ksqlDB all put their reason under "message".
        let message = serde_json::from_str::<serde_json::Value>(&text).ok().and_then(|v| Some(v.get("message")?.as_str()?.to_string()));
        Err(Error::Status { status: status.as_u16(), message: message.unwrap_or_else(|| if text.is_empty() || is_html(&text) { status.to_string() } else { text }) })
    }

    pub async fn json<T: DeserializeOwned>(&self, method: Method, path: &str, body: Option<&serde_json::Value>, content_type: &str) -> Result<T> {
        let text = self.text(method, path, body, content_type).await?;
        // An empty success body reads as null, for calls that return nothing.
        serde_json::from_str(if text.trim().is_empty() { "null" } else { &text }).map_err(|e| Error::Transport(format!("unexpected response: {e}")))
    }
}
