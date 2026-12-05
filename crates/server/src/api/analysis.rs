//! Topic analysis: statistics over the newest records of a topic.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, Query, State};
use ottla_kafka::model::{Message, MessageEvent, MessageQuery, Mode};
use serde::{Deserialize, Serialize};

use super::{MESSAGE_BUFFER, R, S, decoders};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use ottla_serde::Serde as Format;

const DEFAULT_SAMPLE: usize = 10_000;
const MAX_SAMPLE: usize = 200_000;
const DEADLINE: Duration = Duration::from_secs(30);
const TOP_KEYS: usize = 10;
/// Keys counted exactly; past this, new keys only add to `distinctKeys` being a lower bound.
const MAX_KEYS: usize = 100_000;

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Params {
    sample: Option<usize>,
}

#[derive(Serialize, Default, Clone, Copy, PartialEq, Debug, schemars::JsonSchema)]
pub struct Sizes {
    min: usize,
    max: usize,
    sum: u64,
}

impl Sizes {
    fn add(&mut self, n: usize, first: bool) {
        self.min = if first { n } else { self.min.min(n) };
        self.max = self.max.max(n);
        self.sum += n as u64;
    }
}

#[derive(Serialize, Default, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PartitionStats {
    messages: u64,
    bytes: u64,
    min_offset: i64,
    max_offset: i64,
}

#[derive(Serialize, Default, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "TopicAnalysis")]
pub struct Analysis {
    /// Records looked at: the newest ones, up to the sample size.
    messages: u64,
    /// The sample or the time ran out before the start of the topic.
    cut: bool,
    partial: bool,
    min_timestamp: Option<i64>,
    max_timestamp: Option<i64>,
    null_keys: u64,
    null_values: u64,
    with_headers: u64,
    key_size: Sizes,
    value_size: Sizes,
    distinct_keys: usize,
    /// `distinctKeys` stopped counting at its cap.
    distinct_keys_capped: bool,
    /// Most frequent keys, as their previews.
    top_keys: Vec<(String, u64)>,
    partitions: BTreeMap<i32, PartitionStats>,
    /// Records per hour, by epoch-millisecond start of the hour.
    hourly: BTreeMap<i64, u64>,
}

#[derive(Default)]
struct Acc {
    out: Analysis,
    keys: HashMap<String, u64>,
    keyed: u64,
    valued: u64,
}

impl Acc {
    fn add(&mut self, m: Message) {
        let o = &mut self.out;
        o.messages += 1;
        o.min_timestamp = Some(o.min_timestamp.map_or(m.timestamp, |t| t.min(m.timestamp)));
        o.max_timestamp = Some(o.max_timestamp.map_or(m.timestamp, |t| t.max(m.timestamp)));
        *o.hourly.entry(m.timestamp.div_euclid(3_600_000) * 3_600_000).or_default() += 1;
        o.with_headers += u64::from(!m.headers.is_empty());
        let p = o.partitions.entry(m.partition).or_insert(PartitionStats { min_offset: m.offset, max_offset: m.offset, ..Default::default() });
        p.messages += 1;
        p.bytes += (m.key_size + m.value_size) as u64;
        p.min_offset = p.min_offset.min(m.offset);
        p.max_offset = p.max_offset.max(m.offset);
        // Sizes describe the keys and values that exist; nulls are counted apart.
        match m.key {
            Some(k) => {
                o.key_size.add(m.key_size, self.keyed == 0);
                self.keyed += 1;
                if self.keys.len() < MAX_KEYS || self.keys.contains_key(&k) {
                    *self.keys.entry(k).or_default() += 1;
                } else {
                    o.distinct_keys_capped = true;
                }
            }
            None => o.null_keys += 1,
        }
        match m.value {
            Some(_) => {
                o.value_size.add(m.value_size, self.valued == 0);
                self.valued += 1;
            }
            None => o.null_values += 1,
        }
    }

    fn finish(mut self) -> Analysis {
        self.out.distinct_keys = self.keys.len();
        let mut top: Vec<_> = self.keys.into_iter().collect();
        top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        top.truncate(TOP_KEYS);
        self.out.top_keys = top;
        self.out
    }
}

pub async fn run(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Query(q): Query<Params>) -> R<Analysis> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    let limit = q.sample.unwrap_or(DEFAULT_SAMPLE).clamp(1, MAX_SAMPLE);
    let query = MessageQuery {
        mode: Mode::Backward,
        partitions: vec![],
        seek: None,
        until: None,
        limit,
        filter: None,
        decode: decoders(Format::default(), Format::default(), s.masks(&c, &name), None, &Default::default()),
        full: false,
    };
    let b = s.backend(&c).await?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
    let topic = name.clone();
    let read = tokio::spawn(async move { b.messages(&topic, query, tx).await });
    let (mut acc, started) = (Acc::default(), Instant::now());
    loop {
        // Dropping the receiver on a timeout stops the read.
        let Ok(event) = tokio::time::timeout_at((started + DEADLINE).into(), rx.recv()).await else {
            acc.out.cut = true;
            break;
        };
        match event {
            Some(MessageEvent::Message(m)) => acc.add(m),
            Some(MessageEvent::Done(d)) => {
                acc.out.cut = d.more;
                acc.out.partial = d.partial;
            }
            Some(MessageEvent::Error(e)) => return Err(ApiError::bad_request(e)),
            Some(MessageEvent::Progress { .. }) => {}
            None => break,
        }
    }
    drop(rx);
    if !acc.out.cut {
        read.await.map_err(|e| ApiError::bad_request(e.to_string()))??;
    }
    Ok(Json(acc.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(partition: i32, offset: i64, key: Option<&str>, value: Option<&str>) -> Message {
        Message {
            partition,
            offset,
            timestamp: 3_600_000 + offset,
            key: key.map(Into::into),
            value: value.map(Into::into),
            key_size: key.map_or(0, str::len),
            value_size: value.map_or(0, str::len),
            headers: vec![],
            truncated: false,
            fallback: false,
        }
    }

    #[test]
    fn counts_nulls_apart_from_sizes_and_ranks_keys() {
        let mut acc = Acc::default();
        for m in [msg(0, 5, Some("a"), Some("xxxx")), msg(0, 4, Some("a"), None), msg(1, 9, None, Some("yy")), msg(0, 3, Some("bb"), Some("z"))] {
            acc.add(m);
        }
        let out = acc.finish();
        assert_eq!((out.messages, out.null_keys, out.null_values, out.distinct_keys), (4, 1, 1, 2));
        assert_eq!(out.key_size, Sizes { min: 1, max: 2, sum: 4 });
        assert_eq!(out.value_size, Sizes { min: 1, max: 4, sum: 7 });
        assert_eq!(out.top_keys, vec![("a".to_string(), 2), ("bb".to_string(), 1)]);
        assert_eq!((out.partitions[&0].min_offset, out.partitions[&0].max_offset, out.partitions[&0].messages), (3, 5, 3));
        assert_eq!(out.hourly, BTreeMap::from([(3_600_000, 4)]));
    }
}
