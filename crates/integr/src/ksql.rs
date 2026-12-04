//! ksqlDB REST API.

use std::time::{Duration, Instant};

use reqwest::Method;
use serde_json::{Value, json};

use crate::http::Http;
use crate::{Endpoint, Error, Result};

const JSON: &str = "application/vnd.ksql.v1+json";

pub struct Ksql {
    http: Http,
    client: reqwest::Client,
    endpoint: Endpoint,
}

/// What a query produced before its limit, its deadline or its end.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[schemars(rename = "KsqlRows")]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// The read stopped at the row limit or the deadline; a push query always does.
    pub cut: bool,
}

impl Ksql {
    pub fn new(endpoint: &Endpoint) -> Self {
        Self { http: Http::new(endpoint), client: reqwest::Client::new(), endpoint: Endpoint { url: endpoint.url.trim_end_matches('/').to_string(), ..endpoint.clone() } }
    }

    pub async fn info(&self) -> Result<Value> {
        self.http.json(Method::GET, "/info", None, JSON).await
    }

    /// Anything but a query: DDL, SHOW, DESCRIBE, TERMINATE, ...
    pub async fn statement(&self, ksql: &str) -> Result<Value> {
        self.http.json(Method::POST, "/ksql", Some(&json!({ "ksql": ksql, "streamsProperties": {} })), JSON).await
    }

    /// Runs a SELECT, reading until `max_rows`, `deadline` or the end of a pull query.
    pub async fn query(&self, ksql: &str, max_rows: usize, deadline: Duration) -> Result<Rows> {
        let mut req = self.client.post(format!("{}/query", self.endpoint.url)).header("content-type", JSON).body(json!({ "ksql": ksql, "streamsProperties": {} }).to_string());
        if let Some(user) = &self.endpoint.username {
            req = req.basic_auth(user, self.endpoint.password.as_ref());
        }
        let mut res = req.send().await.map_err(|e| Error::Transport(e.to_string()))?;
        if !res.status().is_success() {
            let status = res.status().as_u16();
            let text = res.text().await.unwrap_or_default();
            let message = serde_json::from_str::<Value>(&text).ok().and_then(|v| Some(v.get("message")?.as_str()?.to_string()));
            return Err(Error::Status { status, message: message.unwrap_or(text) });
        }
        let started = Instant::now();
        let mut out = Rows { columns: vec![], rows: vec![], cut: false };
        let mut buf = Vec::new();
        loop {
            let left = deadline.saturating_sub(started.elapsed());
            let chunk = match tokio::time::timeout(left, res.chunk()).await {
                Ok(c) => c.map_err(|e| Error::Transport(e.to_string()))?,
                Err(_) => break out.cut = true,
            };
            let Some(chunk) = chunk else { break };
            buf.extend_from_slice(&chunk);
            // One JSON object per line, inside an array that is only closed when the query ends.
            while let Some(nl) = buf.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = buf.drain(..=nl).collect();
                parse_line(&line, &mut out)?;
            }
            if out.rows.len() >= max_rows {
                out.rows.truncate(max_rows);
                out.cut = true;
                return Ok(out);
            }
        }
        parse_line(&buf, &mut out)?;
        Ok(out)
    }
}

fn parse_line(line: &[u8], out: &mut Rows) -> Result<()> {
    let text = String::from_utf8_lossy(line);
    // The old dialect wraps its lines in one array, hence the stray brackets and commas.
    let text = text.trim().trim_end_matches(',');
    let text = text.strip_prefix("[{").map_or(text, |_| &text[1..]);
    let text = text.strip_suffix("}]").map_or(text, |_| &text[..text.len() - 1]);
    // Two dialects, by server version: {"header":{"schema":"`A` STRING, ..."}} then {"row":{"columns":[..]}},
    // or {"columnNames":[..]} then one bare array per row.
    let Ok(v) = serde_json::from_str::<Value>(text) else { return Ok(()) };
    if let Some(schema) = v.pointer("/header/schema").and_then(Value::as_str) {
        out.columns = schema.split('`').skip(1).step_by(2).map(str::to_string).collect();
    } else if let Some(names) = v.get("columnNames").and_then(Value::as_array) {
        out.columns = names.iter().filter_map(|n| n.as_str().map(str::to_string)).collect();
    } else if let Some(cols) = v.pointer("/row/columns").and_then(Value::as_array) {
        out.rows.push(cols.clone());
    } else if let Value::Array(row) = v {
        out.rows.push(row);
    } else if let Some(msg) = v.get("errorMessage").and_then(|e| e.get("message").or(Some(e))).and_then(Value::as_str) {
        return Err(Error::Status { status: 400, message: msg.to_string() });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_header_rows_and_errors_from_stream_lines() {
        let mut out = Rows { columns: vec![], rows: vec![], cut: false };
        parse_line(br#"[{"header":{"queryId":"q","schema":"`ID` STRING"}},"#, &mut out).unwrap();
        parse_line(br#"{"row":{"columns":["a",1]}},"#, &mut out).unwrap();
        parse_line(br#"{"finalMessage":"Limit Reached"}]"#, &mut out).unwrap();
        parse_line(b"", &mut out).unwrap();
        assert_eq!((out.columns.clone(), out.rows.len()), (vec!["ID".to_string()], 1));
        parse_line(br#"{"queryId":"q","columnNames":["K","V"],"columnTypes":["STRING","STRING"]}"#, &mut out).unwrap();
        parse_line(br#"["a","b"]"#, &mut out).unwrap();
        assert_eq!((out.columns.clone(), out.rows.len(), &out.rows[1]), (vec!["K".to_string(), "V".to_string()], 2, &vec![json!("a"), json!("b")]));
        assert!(parse_line(br#"{"errorMessage":{"message":"boom"}}"#, &mut out).is_err());
    }
}
