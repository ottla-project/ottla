//! Buf Schema Registry: a module's descriptors over its reflection API (Connect, binary protobuf).

use std::time::Duration;

use serde::Deserialize;

use crate::{Error, Result};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BsrConfig {
    /// `buf.build/acme/events`; the first part is the registry's host.
    pub module: String,
    /// A commit, label or tag; the default label's latest when left out.
    pub version: Option<String>,
    /// For private modules.
    pub token: Option<String>,
    /// Instead of `https://<host>`.
    pub url: Option<String>,
}

fn varint(mut n: usize, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// A length-delimited field.
fn field(number: u8, value: &[u8], out: &mut Vec<u8>) {
    out.push(number << 3 | 2);
    varint(value.len(), out);
    out.extend_from_slice(value);
}

/// The first length-delimited field numbered `number` of a message.
fn first(mut b: &[u8], number: u64) -> Option<&[u8]> {
    let read = |b: &mut &[u8]| -> Option<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let (byte, rest) = b.split_first()?;
            *b = rest;
            n |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(n);
            }
        }
        None
    };
    while !b.is_empty() {
        let key = read(&mut b)?;
        match key & 7 {
            0 => drop(read(&mut b)?),
            1 => b = b.get(8..)?,
            5 => b = b.get(4..)?,
            2 => {
                let len = usize::try_from(read(&mut b)?).ok()?;
                let (value, rest) = b.split_at_checked(len)?;
                if key >> 3 == number {
                    return Some(value);
                }
                b = rest;
            }
            _ => return None,
        }
    }
    None
}

/// A serialized `FileDescriptorSet` with what the named messages need.
pub async fn descriptors(cfg: &BsrConfig, symbols: &[String]) -> Result<Vec<u8>> {
    let host = cfg.module.split('/').next().unwrap_or_default();
    let base = cfg.url.clone().unwrap_or_else(|| format!("https://{host}"));
    let url = format!("{}/buf.reflect.v1beta1.FileDescriptorSetService/GetFileDescriptorSet", base.trim_end_matches('/'));
    // GetFileDescriptorSetRequest { module = 1; version = 2; repeated symbols = 3 }
    let mut body = vec![];
    field(1, cfg.module.as_bytes(), &mut body);
    if let Some(v) = &cfg.version {
        field(2, v.as_bytes(), &mut body);
    }
    for s in symbols {
        field(3, s.as_bytes(), &mut body);
    }
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default();
    let mut req = client.post(&url).header("content-type", "application/proto").header("connect-protocol-version", "1").body(body);
    if let Some(t) = &cfg.token {
        req = req.bearer_auth(t);
    }
    let res = req.send().await.map_err(|e| Error::Transport(format!("{url}: {e}")))?;
    let status = res.status();
    let bytes = res.bytes().await.map_err(|e| Error::Transport(e.to_string()))?;
    if !status.is_success() {
        // Connect errors are JSON whatever was asked for.
        let message = serde_json::from_slice::<serde_json::Value>(&bytes).ok().and_then(|v| Some(v.get("message")?.as_str()?.to_string()));
        return Err(Error::Status { status: status.as_u16(), message: message.unwrap_or_else(|| status.to_string()) });
    }
    // GetFileDescriptorSetResponse { file_descriptor_set = 1; version = 2 }
    first(&bytes, 1).map(<[u8]>::to_vec).ok_or_else(|| Error::Transport("unexpected response: no descriptors in it".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn asks_in_protobuf_and_reads_the_set_out() {
        use axum::http::HeaderMap;
        let app = axum::Router::new().route(
            "/buf.reflect.v1beta1.FileDescriptorSetService/GetFileDescriptorSet",
            axum::routing::post(|h: HeaderMap, body: axum::body::Bytes| async move {
                assert_eq!((h["content-type"].to_str().unwrap(), h["authorization"].to_str().unwrap()), ("application/proto", "Bearer t0k"));
                let s = |n| std::str::from_utf8(first(&body, n).unwrap()).unwrap().to_string();
                if s(1) != "bsr.test/acme/events" {
                    return (axum::http::StatusCode::NOT_FOUND, r#"{"code":"not_found","message":"no such repository"}"#.as_bytes().to_vec());
                }
                assert_eq!((s(2), s(3)), ("main".to_string(), "shop.Order".to_string()));
                // version first, then a 200-byte set: its length takes two bytes.
                let mut out = vec![];
                field(2, b"abc", &mut out);
                field(1, &[7; 200], &mut out);
                (axum::http::StatusCode::OK, out)
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Some(format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move { axum::serve(listener, app).await });
        let cfg = BsrConfig { module: "bsr.test/acme/events".into(), version: Some("main".into()), token: Some("t0k".into()), url };
        assert_eq!(descriptors(&cfg, &["shop.Order".into()]).await.unwrap(), vec![7; 200]);
        let missing = BsrConfig { module: "bsr.test/acme/nope".into(), ..cfg };
        assert_eq!(descriptors(&missing, &[]).await.unwrap_err().to_string(), "no such repository");
    }
}
