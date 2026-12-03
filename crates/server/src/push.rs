//! Pushes what `/metrics` serves, unfiltered, to a PushGateway and to a Prometheus remote-write endpoint.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ottla_integr::Endpoint;
use serde::Deserialize;

use crate::scrape::Series;

/// `[metrics]`: where to push, on the stats interval.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushConfig {
    pub pushgateway: Option<Pushgateway>,
    pub remote_write: Option<Endpoint>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Pushgateway {
    #[serde(flatten)]
    pub endpoint: Endpoint,
    #[serde(default = "default_job")]
    pub job: String,
}

fn default_job() -> String {
    "ottla".into()
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// A length-delimited protobuf field.
fn field(out: &mut Vec<u8>, number: u8, body: &[u8]) {
    out.push(number << 3 | 2);
    varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

/// A remote-write 1.0 `WriteRequest`: one sample per series, labels sorted by name.
fn write_request(series: &[Series], ts_ms: i64) -> Vec<u8> {
    let mut out = vec![];
    for s in series {
        let mut labels: Vec<(&str, &str)> = s.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        labels.push(("__name__", &s.name));
        labels.sort_unstable();
        let mut ts = vec![];
        for (k, v) in labels {
            let mut label = vec![];
            field(&mut label, 1, k.as_bytes());
            field(&mut label, 2, v.as_bytes());
            field(&mut ts, 1, &label);
        }
        let mut sample = vec![1 << 3 | 1];
        sample.extend_from_slice(&s.value.to_le_bytes());
        sample.push(2 << 3);
        varint(&mut sample, ts_ms as u64);
        field(&mut ts, 2, &sample);
        field(&mut out, 1, &ts);
    }
    out
}

async fn send(req: reqwest::RequestBuilder, e: &Endpoint) -> Result<(), String> {
    let req = match &e.username {
        Some(user) => req.basic_auth(user, e.password.as_ref()),
        None => req,
    };
    let res = req.send().await.map_err(|err| format!("{}: {err}", e.url))?;
    if res.status().is_success() {
        return Ok(());
    }
    Err(format!("{}: {} {}", e.url, res.status(), res.text().await.unwrap_or_default().trim()))
}

async fn push(client: &reqwest::Client, cfg: &PushConfig, text: String) {
    if let Some(p) = &cfg.pushgateway {
        // PUT replaces everything this job pushed before, so series of deleted topics go away.
        let url = format!("{}/metrics/job/{}", p.endpoint.url.trim_end_matches('/'), p.job);
        if let Err(e) = send(client.put(url).header("content-type", "text/plain; version=0.0.4").body(text.clone()), &p.endpoint).await {
            tracing::warn!("pushgateway: {e}");
        }
    }
    if let Some(e) = &cfg.remote_write {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
        let body = write_request(&crate::scrape::parse(&text).series, now);
        let Ok(body) = snap::raw::Encoder::new().compress_vec(&body) else { return };
        let req = client.post(&e.url).header("content-type", "application/x-protobuf").header("content-encoding", "snappy").header("x-prometheus-remote-write-version", "0.1.0").body(body);
        if let Err(e) = send(req, e).await {
            tracing::warn!("remote write: {e}");
        }
    }
}

pub fn spawn(shared: crate::state::Shared) {
    tokio::spawn(async move {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default();
        loop {
            let state = shared.get();
            if state.push.pushgateway.is_none() && state.push.remote_write.is_none() {
                tokio::time::sleep(crate::stats::IDLE).await;
                continue;
            }
            let every = if state.stats_interval.is_zero() { Duration::from_secs(60) } else { state.stats_interval };
            let started = tokio::time::Instant::now();
            push(&client, &state.push, crate::metrics::text(&state, None).await).await;
            drop(state);
            tokio::time::sleep_until(started + every).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_a_write_request() {
        let s = Series { name: "m".into(), labels: vec![("b".into(), "2".into()), ("A".into(), "1".into())], value: 1.5 };
        let label = |k: &str, v: &str| [&[0x0a, (k.len() + v.len() + 4) as u8, 0x0a, k.len() as u8][..], k.as_bytes(), &[0x12, v.len() as u8], v.as_bytes()].concat();
        let sample = [&[0x12, 12, 0x09][..], &1.5f64.to_le_bytes(), &[0x10, 0xac, 0x02]].concat();
        let ts = [label("A", "1"), label("__name__", "m"), label("b", "2"), sample].concat();
        assert_eq!(write_request(&[s], 300), [&[0x0a, ts.len() as u8][..], &ts].concat());
    }
}
