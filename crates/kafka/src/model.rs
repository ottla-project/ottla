use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Cluster {
    pub cluster_id: String,
    pub controller_id: i32,
    pub brokers: Vec<Broker>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Topic {
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<Partition>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Partition {
    pub id: i32,
    pub leader: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub start_offset: Option<i64>,
    pub end_offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TopicSummary {
    pub name: String,
    pub internal: bool,
    pub partitions: usize,
    pub replication_factor: usize,
    pub out_of_sync_replicas: usize,
    pub offline_partitions: usize,
    /// Offset span, an upper bound on the record count.
    pub messages: Option<i64>,
}

impl Topic {
    pub fn summary(&self) -> TopicSummary {
        let p = &self.partitions;
        TopicSummary {
            name: self.name.clone(),
            internal: self.internal,
            partitions: p.len(),
            replication_factor: p.first().map_or(0, |p| p.replicas.len()),
            out_of_sync_replicas: p.iter().map(|p| p.replicas.len().saturating_sub(p.isr.len())).sum(),
            offline_partitions: p.iter().filter(|p| p.leader.is_none()).count(),
            messages: p.iter().map(|p| Some(p.end_offset? - p.start_offset?)).sum(),
        }
    }
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub id: String,
    /// classic, consumer, share, streams
    pub group_type: Option<String>,
    pub state: Option<String>,
    pub coordinator: i32,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GroupDetail {
    #[serde(flatten)]
    pub group: Group,
    pub assignor: Option<String>,
    /// False when the broker cannot describe the members (a share group on a broker without ShareGroupDescribe v1).
    pub members_known: bool,
    pub members: Vec<GroupMember>,
    pub offsets: Vec<GroupOffset>,
    /// Streams groups only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topology: Option<Topology>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Topology {
    pub epoch: i32,
    pub subtopologies: Vec<Subtopology>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Subtopology {
    pub id: String,
    pub source_topics: Vec<String>,
    pub repartition_source_topics: Vec<String>,
    pub repartition_sink_topics: Vec<String>,
    pub changelog_topics: Vec<String>,
}

/// A streams member's tasks, each named `<subtopology>_<partition>`.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemberTasks {
    pub active: Vec<String>,
    pub standby: Vec<String>,
    pub warmup: Vec<String>,
    /// False while the member still moves towards its target assignment.
    pub reconciled: bool,
    pub topology_epoch: i32,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GroupMember {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    pub instance_id: Option<String>,
    pub assignments: Vec<Assignment>,
    /// Streams groups only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tasks: Option<MemberTasks>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Assignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GroupOffset {
    pub topic: String,
    pub partition: i32,
    /// Committed offset; for a share group, the share-partition start offset (absent until first read).
    pub offset: Option<i64>,
    pub end_offset: Option<i64>,
    pub lag: Option<i64>,
    pub member_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Option<String>,
    pub key_size: usize,
    pub value_size: usize,
    pub headers: Vec<Header>,
    /// Key, value or a header was cut to a preview; fetch the single record for the rest.
    pub truncated: bool,
    /// The key or value did not fit its decoder and is shown as text instead.
    pub fallback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Header {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Oldest first, from the seek point up to the end as of the request.
    Forward,
    /// Newest first, from the seek point down.
    #[default]
    Backward,
    /// New records as they arrive, until the receiver goes away.
    Tailing,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Seek {
    /// Forward and tailing start here; backward starts here and includes it.
    Offset(i64),
    /// Forward and tailing start at the first record at or after it; backward reads what is older.
    Timestamp(i64),
    /// Per-partition position from a previous [`Done`]; partitions it omits are skipped.
    Cursor(HashMap<i32, i64>),
}

/// A record as fetched, before any preview cut.
pub struct RecordView<'a> {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: Vec<(&'a str, Option<&'a [u8]>)>,
}

/// Where a bounded read stops, short of the partition's own start or end.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Until {
    /// The last offset read, inclusive.
    Offset(i64),
    /// Forward stops before the first record at or after it; backward stops after reading that record.
    /// With a timestamp seek this makes both directions read the same half-open time range.
    Timestamp(i64),
}

pub type RecordFilter = Arc<dyn Fn(&RecordView) -> bool + Send + Sync>;

/// Renders bytes as text; `None` when they do not fit the format.
/// The second argument is the record's key, which says what some values are.
pub type Decoder = Arc<dyn Fn(&[u8], Option<&[u8]>) -> Option<String> + Send + Sync>;

/// Absent means lossy UTF-8.
#[derive(Clone, Default)]
pub struct Decoders {
    pub key: Option<Decoder>,
    pub value: Option<Decoder>,
}

#[derive(Clone)]
pub struct MessageQuery {
    pub mode: Mode,
    /// Empty means all.
    pub partitions: Vec<i32>,
    /// Default: the start for forward, the end otherwise.
    pub seek: Option<Seek>,
    /// Ignored when tailing.
    pub until: Option<Until>,
    /// Page size, counted in records that pass the filter; ignored when tailing.
    pub limit: usize,
    pub filter: Option<RecordFilter>,
    pub decode: Decoders,
    /// Whole keys, values and headers instead of previews.
    pub full: bool,
}

/// A record to write. No partition means the producer's partitioner picks one.
#[derive(Debug, Clone, Default)]
pub struct ProduceRecord {
    pub partition: Option<i32>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    /// Epoch milliseconds; the producer's clock when absent.
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Produced {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
}

#[derive(Debug, Clone)]
pub enum MessageEvent {
    Message(Message),
    /// Sent while a filtered read scans, so a selective filter still shows progress.
    Progress {
        scanned: u64,
    },
    Done(Done),
    /// Sent by the caller of the read when it fails, so one channel carries the whole outcome.
    Error(String),
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Done {
    /// Pass back as [`Seek::Cursor`] with the same mode for the next page.
    pub cursor: BTreeMap<i32, i64>,
    pub more: bool,
    /// Some partitions stopped answering; the page is incomplete.
    pub partial: bool,
    /// Records read, whether or not they passed the filter.
    pub scanned: u64,
}
