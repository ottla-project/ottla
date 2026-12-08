//! Reads that span topics: one stream over several, and copying records from one to another.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use ottla_kafka::model::*;
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};

use super::{MESSAGE_BUFFER, MessagesQuery, R, S, registry_for};
use crate::auth::Access;
use crate::error::ApiError;
use crate::filter::Filter;
use crate::rbac::{Action, Resource, glob};

/// Most topics one stream reads.
const MAX_TOPICS: usize = 50;

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Topics {
    /// Names separated by commas or spaces; `*` in a name matches any run of characters.
    topics: String,
}

/// Names as written, patterns as the readable topics they match. Internal topics only match a pattern that starts with `__`.
fn resolve(asked: &str, all: &[String], readable: impl Fn(&str) -> bool) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for entry in asked.split([',', ' ', '\n']).filter(|e| !e.is_empty()) {
        if entry.contains('*') {
            out.extend(all.iter().filter(|n| glob(entry, n) && (entry.starts_with("__") || !n.starts_with("__")) && readable(n)).cloned());
        } else {
            out.push(entry.to_string());
        }
    }
    out.sort();
    out.dedup();
    out
}

#[derive(Serialize)]
struct Of<'a, T> {
    topic: &'a str,
    #[serde(flatten)]
    inner: &'a T,
}

/// Server-sent events like a topic's own stream, each carrying its `topic`: `message`, `progress`,
/// `done` per topic, `error`, then `end` once every topic is through. `limit` is per topic.
pub async fn stream(
    State(s): S,
    State(shared): State<crate::state::Shared>,
    a: Access,
    sent: axum::http::request::Parts,
    Path(c): Path<String>,
    Query(t): Query<Topics>,
    Query(q): Query<MessagesQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let names = resolve(&t.topics, &b.topic_names().await?, |n| a.allowed(&c, Resource::Topic, Action::MessagesRead, n));
    if names.is_empty() || names.len() > MAX_TOPICS {
        return Err(ApiError::bad_request(format!("{} topics match; name between 1 and {MAX_TOPICS}", names.len())));
    }
    let (tx, rx) = tokio::sync::mpsc::channel::<(Arc<str>, MessageEvent)>(MESSAGE_BUFFER);
    let live = (q.mode == Mode::Tailing).then(|| s.live_read(&a.user)).transpose().map(Arc::new);
    for name in names {
        a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
        let masks = s.masks(&c, &name);
        let mut q = q.clone();
        let filter = q.filter.take().filter(|f| !f.trim().is_empty()).map(|f| Filter::compile(&f, masks.clone())).transpose().map_err(ApiError::bad_request)?;
        let registry = registry_for(&s, &a, &c, &name, q.key_serde, q.value_serde)?;
        let mut query = q.parse(masks, 1000, registry.as_ref())?;
        query.filter = filter.map(|f| f.with_decoders(query.decode.clone()).into_record_filter());
        let ended = (query.mode == Mode::Tailing).then(|| super::lapsed(shared.clone(), s.clone(), sent.uri.clone(), sent.headers.clone(), c.clone(), name.clone()));
        let (b, tx, live, topic) = (b.clone(), tx.clone(), live.clone(), Arc::<str>::from(name));
        tokio::spawn(async move {
            let (one, mut events) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
            // The read ends when it is through or its receiver is gone; the relay ends when the read's sender or the client is gone.
            let read = async {
                let _held = live?;
                b.messages(&topic, query, one).await.map_err(|e| e.to_string())
            };
            // A live tail also ends when the caller's access does; dropping the read closes `events`.
            let read = async {
                match ended {
                    Some(ended) => tokio::select! { r = read => r, why = ended => Err(why) },
                    None => read.await,
                }
            };
            let relay = async {
                while let Some(e) = events.recv().await {
                    if tx.send((topic.clone(), e)).await.is_err() {
                        break;
                    }
                }
                drop(events);
            };
            if let (Err(e), ()) = tokio::join!(read, relay) {
                let _ = tx.send((topic.clone(), MessageEvent::Error(e))).await;
            }
        });
    }
    let events = ReceiverStream::new(rx).map(|(topic, e)| {
        let topic = &*topic;
        let event = match &e {
            MessageEvent::Message(m) => Event::default().event("message").json_data(Of { topic, inner: m }),
            MessageEvent::Progress { scanned } => Event::default().event("progress").json_data(serde_json::json!({ "topic": topic, "scanned": scanned })),
            MessageEvent::Done(d) => Event::default().event("done").json_data(Of { topic, inner: d }),
            MessageEvent::Error(msg) => Event::default().event("error").json_data(serde_json::json!({ "topic": topic, "error": format!("{topic}: {msg}") })),
        };
        Ok(event.unwrap_or_else(|e| Event::default().event("error").data(e.to_string())))
    });
    let end = tokio_stream::once(Ok(Event::default().event("end").data("{}")));
    Ok(Sse::new(events.chain(end)).keep_alive(KeepAlive::default()))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CopyRequest {
    /// The source's cluster when absent.
    target_cluster: Option<String>,
    target_topic: String,
    /// All when empty.
    #[serde(default)]
    partitions: Vec<i32>,
    /// Where to start: an offset, or epoch milliseconds; the beginning when neither is given.
    offset: Option<i64>,
    timestamp: Option<i64>,
    /// Where to stop: the last offset copied, or epoch milliseconds; the end as of the request when neither is given.
    to_offset: Option<i64>,
    to_timestamp: Option<i64>,
    /// CEL expression over the record as text; only matching records are copied.
    filter: Option<String>,
    /// The most records to copy; 10 000 when absent, at most 1 000 000.
    limit: Option<usize>,
    /// Write each record to the partition it came from, instead of by key.
    #[serde(default)]
    keep_partition: bool,
    /// Keep each record's timestamp, instead of the time of the copy.
    #[serde(default)]
    keep_timestamp: bool,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct Copied {
    copied: u64,
    /// Records read, whether or not they passed the filter.
    scanned: u64,
    /// The limit was reached with records left.
    more: bool,
    /// Some partitions stopped answering; the copy is incomplete.
    partial: bool,
}

/// Copies records, oldest first and byte for byte, to another topic of this or another cluster.
pub async fn copy(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(r): Json<CopyRequest>) -> R<Copied> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    let target_cluster = r.target_cluster.clone().unwrap_or_else(|| c.clone());
    a.check(&target_cluster, Resource::Topic, Action::MessagesProduce, &r.target_topic)?;
    if target_cluster == c && r.target_topic == name {
        return Err(ApiError::bad_request("the target is the source"));
    }
    let masks = s.masks(&c, &name);
    if masks.key.is_some() || masks.value.is_some() {
        return Err(ApiError::bad_request("this topic is masked; a copy would carry what the mask hides"));
    }
    let seek = match (r.offset, r.timestamp) {
        (Some(o), None) => Some(Seek::Offset(o)),
        (None, Some(t)) => Some(Seek::Timestamp(t)),
        (None, None) => None,
        _ => return Err(ApiError::bad_request("give at most one of offset, timestamp")),
    };
    let until = match (r.to_offset, r.to_timestamp) {
        (Some(o), None) => Some(Until::Offset(o)),
        (None, Some(t)) => Some(Until::Timestamp(t)),
        (None, None) => None,
        _ => return Err(ApiError::bad_request("give at most one of toOffset, toTimestamp")),
    };
    let filter = r.filter.as_deref().filter(|f| !f.trim().is_empty()).map(|f| Filter::compile(f, masks.clone())).transpose().map_err(ApiError::bad_request)?;
    // The read reports records as text; the filter, which sees the bytes, sets each match aside whole.
    let raw: Arc<Mutex<HashMap<(i32, i64), ProduceRecord>>> = Arc::default();
    let (kept, keep_partition, keep_timestamp) = (raw.clone(), r.keep_partition, r.keep_timestamp);
    let tee: RecordFilter = Arc::new(move |v: &RecordView| {
        if filter.as_ref().is_some_and(|f| !f.matches(v)) {
            return false;
        }
        let record = ProduceRecord {
            partition: keep_partition.then_some(v.partition),
            key: v.key.map(<[u8]>::to_vec),
            value: v.value.map(<[u8]>::to_vec),
            headers: v.headers.iter().map(|(k, b)| (k.to_string(), b.map(<[u8]>::to_vec))).collect(),
            timestamp: keep_timestamp.then_some(v.timestamp),
        };
        kept.lock().unwrap_or_else(|e| e.into_inner()).insert((v.partition, v.offset), record);
        true
    });
    let query =
        MessageQuery { mode: Mode::Forward, partitions: r.partitions, seek, until, limit: r.limit.unwrap_or(10_000).clamp(1, 1_000_000), filter: Some(tee), decode: Decoders::default(), full: false };
    let (source, target) = (s.backend(&c).await?, s.backend(&target_cluster).await?);
    let (tx, mut rx) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
    let read = tokio::spawn(async move { source.messages(&name, query, tx).await });
    let mut out = Copied { copied: 0, scanned: 0, more: false, partial: false };
    while let Some(e) = rx.recv().await {
        match e {
            MessageEvent::Message(m) => {
                let record = raw.lock().unwrap_or_else(|e| e.into_inner()).remove(&(m.partition, m.offset));
                if let Some(record) = record {
                    target.produce(&r.target_topic, record).await?;
                    out.copied += 1;
                }
            }
            MessageEvent::Done(d) => (out.scanned, out.more, out.partial) = (d.scanned, d.more, d.partial),
            MessageEvent::Error(e) => return Err(ApiError::bad_request(e)),
            MessageEvent::Progress { .. } => {}
        }
    }
    read.await.map_err(|e| ApiError::bad_request(e.to_string()))??;
    Ok(Json(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_match_readable_topics_and_names_pass_through() {
        let all: Vec<String> = ["orders", "orders-dlq", "payments", "__consumer_offsets"].map(String::from).to_vec();
        assert_eq!(resolve("orders*, payments", &all, |_| true), ["orders", "orders-dlq", "payments"]);
        assert_eq!(resolve("*", &all, |n| n != "payments"), ["orders", "orders-dlq"]);
        assert_eq!(resolve("__*", &all, |_| true), ["__consumer_offsets"]);
        assert_eq!(resolve("missing orders", &all, |_| false), ["missing", "orders"]);
    }
}
