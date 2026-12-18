//! Cluster administration: everything that changes state, and the reads only admin screens need.

use std::collections::{BTreeMap, HashMap};

use futures_util::{StreamExt, stream};
use krafka::KrafkaError;
use krafka::admin::{
    AclBinding, AclFilter, AclOperation, AclPatternType, AclPermissionType, AclResourceType, AlterPartitionReassignmentsOptions, ClientQuotaAlteration, ClientQuotaEntity, ClientQuotaFilter, ConfigOp,
    ConfigResource, ElectionType, ScramCredentialDeletion, ScramCredentialUpsertion, TopicPartition, TopicPartitionReplica,
};
use krafka::auth::ScramMechanism;
use serde::{Deserialize, Serialize};

use crate::krafka_backend::KrafkaBackend;
use crate::{Error, Result};

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct NewTopic {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i16,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ConfigTarget {
    Topic(String),
    Broker(i32),
    Group(String),
    /// A client-metrics subscription (KIP-714).
    ClientMetrics(String),
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ConfigEntry {
    pub name: String,
    /// Absent for sensitive entries.
    pub value: Option<String>,
    /// Where the value comes from: `topic`, `broker`, `default`, ...
    pub source: &'static str,
    pub is_default: bool,
    pub read_only: bool,
    pub sensitive: bool,
    pub doc: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LogDir {
    pub broker: i32,
    pub path: String,
    pub error: Option<String>,
    pub total_bytes: Option<i64>,
    pub usable_bytes: Option<i64>,
    /// Bytes held by the replicas listed.
    pub size: i64,
    pub replicas: Vec<LogDirReplica>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LogDirReplica {
    pub topic: String,
    pub partition: i32,
    pub size: i64,
    pub offset_lag: i64,
    /// Being moved here from another directory.
    pub future: bool,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Reassignment {
    pub topic: String,
    pub partition: i32,
    pub replicas: Vec<i32>,
    pub adding: Vec<i32>,
    pub removing: Vec<i32>,
}

/// Enum fields are Kafka's own names in upper snake case: `TOPIC`, `LITERAL`, `DESCRIBE_CONFIGS`, `ALLOW`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Acl {
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub permission: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ScramUser {
    pub name: String,
    pub credentials: Vec<ScramCredential>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ScramCredential {
    /// `SCRAM-SHA-256` or `SCRAM-SHA-512`
    pub mechanism: String,
    pub iterations: i32,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Transaction {
    pub id: String,
    pub producer_id: i64,
    /// `Ongoing`, `PrepareCommit`, `CompleteAbort`, `Empty`, …
    pub state: String,
    /// The broker that coordinates it.
    pub coordinator: i32,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TransactionDetail {
    pub id: String,
    pub state: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub timeout_ms: u64,
    /// Epoch milliseconds; absent without an open transaction.
    pub started: Option<i64>,
    pub partitions: Vec<TransactionPartition>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct TransactionPartition {
    pub topic: String,
    pub partition: i32,
}

/// Entity keys are `user`, `client-id`, `ip`; a null name is that type's default entity.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Quota {
    pub entity: BTreeMap<String, Option<String>>,
    pub values: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
pub struct QuotaChange {
    pub entity: BTreeMap<String, Option<String>>,
    /// Null removes the quota.
    pub values: BTreeMap<String, Option<f64>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(tag = "to", content = "value", rename_all = "lowercase")]
pub enum ResetTo {
    Earliest,
    Latest,
    /// Clamped to what the partition holds.
    Offset(i64),
    /// The first record at or after it; the end when nothing is that new.
    Timestamp(i64),
    /// Relative to the committed offset; partitions without one are left alone.
    Shift(i64),
}

#[derive(Debug, Clone, Default, Serialize, schemars::JsonSchema)]
pub struct GroupLag {
    /// Summed over the partitions whose lag is known.
    pub lag: i64,
    pub topics: BTreeMap<String, i64>,
}

/// By topic, the timestamp (epoch milliseconds) of the oldest record a share group has not finished; `None` when it
/// has finished them all. A topic that could not be read is left out.
pub type ShareLagTimes = BTreeMap<String, Option<i64>>;

/// Where one partition's replicas should be; the first is the preferred leader.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Move {
    pub topic: String,
    pub partition: i32,
    pub replicas: Vec<i32>,
}

/// A producer the partition leader still remembers.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ActiveProducer {
    pub partition: i32,
    pub producer_id: i64,
    pub producer_epoch: i32,
    pub last_sequence: i32,
    /// Epoch milliseconds of the last write, when known.
    pub last_timestamp: Option<i64>,
    pub coordinator_epoch: i32,
    /// Where its open transaction starts, if it has one.
    pub transaction_start_offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Quorum {
    /// Absent while there is no leader.
    pub leader_id: Option<i32>,
    pub leader_epoch: i32,
    pub high_watermark: i64,
    pub voters: Vec<QuorumMember>,
    pub observers: Vec<QuorumMember>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuorumMember {
    pub id: i32,
    pub log_end_offset: i64,
    /// Records behind the leader's log end.
    pub lag: Option<i64>,
    /// Epoch milliseconds, by the leader's clock.
    pub last_fetch: Option<i64>,
    pub last_caught_up: Option<i64>,
    /// `NAME://host:port`; empty from brokers that do not report them.
    pub endpoints: Vec<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Feature {
    pub name: String,
    /// What the answering broker supports; absent when it only knows the finalized level.
    pub min_supported: Option<i16>,
    pub max_supported: Option<i16>,
    /// The level the cluster runs at; absent when the feature is not finalized.
    pub finalized: Option<i16>,
}

#[async_trait::async_trait]
pub trait Admin: Send + Sync {
    /// Starts every move in one request.
    async fn reassign_all(&self, moves: Vec<Move>) -> Result<()>;
    /// Moves a replica to another log directory of the broker that holds it.
    async fn move_replica(&self, broker: i32, topic: &str, partition: i32, dir: &str) -> Result<()>;
    async fn producers(&self, topic: &str) -> Result<Vec<ActiveProducer>>;
    async fn quorum(&self) -> Result<Quorum>;
    async fn features(&self) -> Result<Vec<Feature>>;
    async fn create_topic(&self, topic: NewTopic) -> Result<()>;
    async fn delete_topic(&self, name: &str) -> Result<()>;
    /// `total` is the new partition count, not the increase.
    async fn add_partitions(&self, topic: &str, total: i32) -> Result<()>;
    /// Deletes each partition's records below the given offset; `-1` means all of them.
    async fn delete_records(&self, topic: &str, before: BTreeMap<i32, i64>) -> Result<()>;
    async fn configs(&self, target: &ConfigTarget) -> Result<Vec<ConfigEntry>>;
    /// Names of the client-metrics subscriptions (KIP-714).
    async fn client_metrics(&self) -> Result<Vec<String>>;
    /// `None` resets the entry to its default.
    async fn alter_configs(&self, target: &ConfigTarget, changes: BTreeMap<String, Option<String>>) -> Result<()>;
    async fn log_dirs(&self) -> Result<Vec<LogDir>>;
    async fn reassignments(&self) -> Result<Vec<Reassignment>>;
    /// `None` cancels the partition's reassignment in progress.
    async fn reassign(&self, topic: &str, partition: i32, replicas: Option<Vec<i32>>) -> Result<()>;
    async fn elect_preferred_leader(&self, topic: &str, partition: i32) -> Result<()>;
    /// Empty `partitions` means all of the topic's. The group must have no active members.
    /// `dry_run` only answers where each partition would land.
    async fn reset_offsets(&self, group: &str, topic: &str, partitions: &[i32], to: ResetTo, dry_run: bool) -> Result<BTreeMap<i32, i64>>;
    /// Forgets the group's offsets for the topic. Kafka refuses while the group still reads it.
    async fn delete_group_offsets(&self, group: &str, topic: &str) -> Result<()>;
    async fn delete_group(&self, id: &str) -> Result<()>;
    /// Lag of every group, by group id. Costs one request round per group.
    async fn group_lags(&self) -> Result<HashMap<String, GroupLag>>;
    /// By share group id. Reads a record per partition with lag.
    async fn share_lag_times(&self) -> Result<HashMap<String, ShareLagTimes>>;
    async fn acls(&self) -> Result<Vec<Acl>>;
    async fn create_acl(&self, acl: Acl) -> Result<()>;
    /// Returns how many bindings were removed.
    async fn delete_acl(&self, acl: Acl) -> Result<usize>;
    async fn scram_users(&self) -> Result<Vec<ScramUser>>;
    async fn upsert_scram(&self, user: &str, mechanism: &str, password: &str, iterations: i32) -> Result<()>;
    async fn delete_scram(&self, user: &str, mechanism: &str) -> Result<()>;
    async fn quotas(&self) -> Result<Vec<Quota>>;
    /// Every transactional id the coordinators know, open or not.
    async fn transactions(&self) -> Result<Vec<Transaction>>;
    async fn transaction(&self, id: &str) -> Result<TransactionDetail>;
    async fn alter_quota(&self, change: QuotaChange) -> Result<()>;
}

/// A broker's refusal is the caller's to fix (bad config value, group still active); the rest is ours.
fn refused(e: KrafkaError) -> Error {
    match e {
        KrafkaError::Broker { .. } | KrafkaError::Config { .. } => Error::Invalid(e.to_string()),
        e => Error::Kafka(e),
    }
}

/// The first failure among per-item results.
fn all<K, V>(results: impl IntoIterator<Item = (K, krafka::Result<V>)>) -> Result<Vec<(K, V)>> {
    results.into_iter().map(|(k, r)| r.map(|v| (k, v)).map_err(refused)).collect()
}

/// `DescribeConfigs` => `DESCRIBE_CONFIGS`
fn upper_snake(debug: &str) -> String {
    let mut out = String::new();
    for (i, c) in debug.chars().enumerate() {
        if c.is_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_uppercase());
    }
    out
}

/// Finds the variant whose name is `s` by walking the wire codes.
fn named<T: std::fmt::Debug>(from_i8: fn(i8) -> T, s: &str, what: &str) -> Result<T> {
    (1..32).map(from_i8).find(|v| upper_snake(&format!("{v:?}")) == s.to_ascii_uppercase()).ok_or_else(|| Error::Invalid(format!("unknown {what}: {s:?}")))
}

fn binding(a: &Acl) -> Result<AclBinding> {
    let mut b = AclBinding::new(
        named(AclResourceType::from_i8, &a.resource_type, "resource type")?,
        &a.resource_name,
        &a.principal,
        &a.host,
        named(AclOperation::from_i8, &a.operation, "operation")?,
        named(AclPermissionType::from_i8, &a.permission, "permission")?,
    );
    b.pattern_type = named(AclPatternType::from_i8, &a.pattern_type, "pattern type")?;
    Ok(b)
}

/// SCRAM's SaltedPassword (RFC 5802), the form a broker takes a credential in.
fn salted_password(m: ScramMechanism, password: &str, salt: &[u8], rounds: u32) -> Result<Vec<u8>> {
    use pbkdf2::pbkdf2_hmac;
    let mut out = vec![0u8; m.hash_length()];
    match m {
        ScramMechanism::Sha256 => pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), salt, rounds, &mut out),
        ScramMechanism::Sha512 => pbkdf2_hmac::<sha2::Sha512>(password.as_bytes(), salt, rounds, &mut out),
        _ => return Err(Error::Invalid(format!("unsupported SCRAM mechanism: {}", m.mechanism_name()))),
    }
    Ok(out)
}

fn mechanism(s: &str) -> Result<ScramMechanism> {
    [ScramMechanism::Sha256, ScramMechanism::Sha512].into_iter().find(|m| m.mechanism_name() == s).ok_or_else(|| Error::Invalid(format!("unknown SCRAM mechanism: {s:?}")))
}

fn source(code: i8) -> &'static str {
    match code {
        1 => "topic",
        2 => "broker",
        3 => "broker default",
        4 => "static broker",
        5 => "default",
        6 => "broker logger",
        7 => "client metrics",
        8 => "group",
        _ => "unknown",
    }
}

fn resource(t: &ConfigTarget) -> ConfigResource {
    match t {
        ConfigTarget::Topic(name) => ConfigResource::topic(name),
        ConfigTarget::Broker(id) => ConfigResource::broker(*id),
        ConfigTarget::Group(id) => ConfigResource::group(id),
        ConfigTarget::ClientMetrics(name) => ConfigResource::client_metrics(name),
    }
}

/// Groups described at once when collecting lag.
const LAG_CONCURRENCY: usize = 8;

#[async_trait::async_trait]
impl Admin for KrafkaBackend {
    async fn create_topic(&self, t: NewTopic) -> Result<()> {
        let mut topic = krafka::admin::NewTopic::new(&t.name, t.partitions, t.replication_factor).map_err(refused)?;
        for (k, v) in t.configs {
            topic = topic.with_config(k, v);
        }
        all(self.admin.create_topics([topic], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn delete_topic(&self, name: &str) -> Result<()> {
        all(self.admin.delete_topics([name], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn add_partitions(&self, topic: &str, total: i32) -> Result<()> {
        all(self.admin.create_partitions([(topic, total)], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn delete_records(&self, topic: &str, before: BTreeMap<i32, i64>) -> Result<()> {
        let before = before.into_iter().map(|(p, o)| (TopicPartition::new(topic, p), o));
        all(self.admin.delete_records(before, Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn client_metrics(&self) -> Result<Vec<String>> {
        let listed = self.admin.list_config_resources([krafka::admin::ConfigResourceType::ClientMetrics], Default::default()).await?;
        let mut names: Vec<String> = listed.into_iter().map(|r| r.name).collect();
        names.sort();
        Ok(names)
    }

    async fn configs(&self, target: &ConfigTarget) -> Result<Vec<ConfigEntry>> {
        let described = self.admin.describe_configs([resource(target)], krafka::admin::DescribeConfigsOptions::default().include_documentation(true)).await?;
        let (_, entries) = all(described)?.pop().ok_or_else(|| Error::NotFound("config".into()))?;
        let mut entries: Vec<ConfigEntry> = entries
            .into_iter()
            .map(|e| ConfigEntry {
                source: source(e.config_source),
                is_default: e.is_default || e.config_source == 5,
                read_only: e.read_only,
                sensitive: e.is_sensitive,
                doc: e.documentation,
                value: e.value,
                name: e.name,
            })
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    async fn alter_configs(&self, target: &ConfigTarget, changes: BTreeMap<String, Option<String>>) -> Result<()> {
        let ops = changes
            .into_iter()
            .map(|(name, v)| match v {
                Some(v) => ConfigOp::set(name, v),
                None => ConfigOp::delete(name),
            })
            .collect();
        all(self.admin.incremental_alter_configs([(resource(target), ops)], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn log_dirs(&self) -> Result<Vec<LogDir>> {
        let brokers = self.admin.describe_cluster(Default::default()).await?.brokers.into_iter().map(|b| b.id);
        let by_broker = self.admin.describe_log_dirs(brokers, Default::default()).await?;
        let mut dirs: Vec<LogDir> = by_broker
            .into_iter()
            .flat_map(|(broker, r)| match r {
                Ok(dirs) => dirs.into_iter().map(|(path, d)| (broker, path, d)).collect::<Vec<_>>(),
                Err(e) => vec![(broker, String::new(), Err(e))],
            })
            .map(|(broker, path, d)| match d {
                Ok(d) => {
                    let mut replicas: Vec<LogDirReplica> =
                        d.replicas.into_iter().map(|(tp, r)| LogDirReplica { topic: tp.topic, partition: tp.partition, size: r.size, offset_lag: r.offset_lag, future: r.is_future }).collect();
                    replicas.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
                    LogDir { broker, path, error: None, total_bytes: d.total_bytes, usable_bytes: d.usable_bytes, size: replicas.iter().map(|r| r.size).sum(), replicas }
                }
                Err(e) => LogDir { broker, path, error: Some(e.to_string()), total_bytes: None, usable_bytes: None, size: 0, replicas: vec![] },
            })
            .collect();
        dirs.sort_by(|a, b| a.broker.cmp(&b.broker).then(a.path.cmp(&b.path)));
        Ok(dirs)
    }

    async fn reassignments(&self) -> Result<Vec<Reassignment>> {
        let mut list: Vec<Reassignment> = self
            .admin
            .list_partition_reassignments(Default::default())
            .await?
            .into_iter()
            .map(|(tp, r)| Reassignment { topic: tp.topic, partition: tp.partition, replicas: r.replicas, adding: r.adding_replicas, removing: r.removing_replicas })
            .collect();
        list.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
        Ok(list)
    }

    async fn reassign(&self, topic: &str, partition: i32, replicas: Option<Vec<i32>>) -> Result<()> {
        let targets = [(TopicPartition::new(topic, partition), replicas)];
        let options = AlterPartitionReassignmentsOptions::default().allow_replication_factor_change(true);
        all(self.admin.alter_partition_reassignments(targets, options).await.map_err(refused)?).map(drop)
    }

    async fn reassign_all(&self, moves: Vec<Move>) -> Result<()> {
        let targets: Vec<_> = moves.into_iter().map(|m| (TopicPartition::new(m.topic, m.partition), Some(m.replicas))).collect();
        let options = AlterPartitionReassignmentsOptions::default().allow_replication_factor_change(true);
        all(self.admin.alter_partition_reassignments(targets, options).await.map_err(refused)?).map(drop)
    }

    async fn move_replica(&self, broker: i32, topic: &str, partition: i32, dir: &str) -> Result<()> {
        let moves = [(TopicPartitionReplica::new(topic, partition, broker), dir.to_string())];
        all(self.admin.alter_replica_log_dirs(moves, Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn producers(&self, topic: &str) -> Result<Vec<ActiveProducer>> {
        use crate::KafkaBackend;
        let t = self.topics(&[topic.to_string()]).await?.pop().ok_or_else(|| Error::NotFound(format!("topic {topic}")))?;
        let tps = t.partitions.iter().map(|p| TopicPartition::new(topic, p.id));
        let by_tp = self.admin.describe_producers(tps, Default::default()).await.map_err(refused)?;
        let mut out: Vec<ActiveProducer> = by_tp
            .into_iter()
            .filter_map(|(tp, r)| Some((tp, r.ok()?)))
            .flat_map(|(tp, states)| {
                states.into_iter().map(move |s| ActiveProducer {
                    partition: tp.partition,
                    producer_id: s.producer_id,
                    producer_epoch: s.producer_epoch,
                    last_sequence: s.last_sequence,
                    last_timestamp: (s.last_timestamp >= 0).then_some(s.last_timestamp),
                    coordinator_epoch: s.coordinator_epoch,
                    transaction_start_offset: s.current_transaction_start_offset,
                })
            })
            .collect();
        out.sort_by_key(|p| (p.partition, p.producer_id));
        Ok(out)
    }

    async fn quorum(&self) -> Result<Quorum> {
        let q = self.admin.describe_metadata_quorum(Default::default()).await.map_err(refused)?;
        let end = q.voters.iter().find(|v| v.replica_id == q.leader_id).map(|v| v.log_end_offset);
        let member = |r: &krafka::admin::QuorumReplica| QuorumMember {
            id: r.replica_id,
            log_end_offset: r.log_end_offset,
            lag: end.filter(|_| r.log_end_offset >= 0).map(|e| (e - r.log_end_offset).max(0)),
            last_fetch: r.last_fetch_timestamp,
            last_caught_up: r.last_caught_up_timestamp,
            endpoints: q.nodes.iter().filter(|n| n.node_id == r.replica_id).flat_map(|n| &n.listeners).map(|l| format!("{}://{}:{}", l.name, l.host, l.port)).collect(),
        };
        Ok(Quorum {
            leader_id: (q.leader_id >= 0).then_some(q.leader_id),
            leader_epoch: q.leader_epoch,
            high_watermark: q.high_watermark,
            voters: q.voters.iter().map(member).collect(),
            observers: q.observers.iter().map(member).collect(),
        })
    }

    async fn features(&self) -> Result<Vec<Feature>> {
        let f = self.admin.describe_features(Default::default()).await.map_err(refused)?;
        let mut by_name: BTreeMap<String, Feature> = BTreeMap::new();
        fn slot<'a>(m: &'a mut BTreeMap<String, Feature>, name: &str) -> &'a mut Feature {
            m.entry(name.to_string()).or_insert_with(|| Feature { name: name.to_string(), min_supported: None, max_supported: None, finalized: None })
        }
        for s in &f.supported {
            let e = slot(&mut by_name, &s.name);
            (e.min_supported, e.max_supported) = (Some(s.min_version), Some(s.max_version));
        }
        for s in &f.finalized {
            slot(&mut by_name, &s.name).finalized = Some(s.max_version_level);
        }
        Ok(by_name.into_values().collect())
    }

    async fn elect_preferred_leader(&self, topic: &str, partition: i32) -> Result<()> {
        let tps = Some(vec![TopicPartition::new(topic, partition)]);
        all(self.admin.elect_leaders(ElectionType::Preferred, tps, Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn reset_offsets(&self, group: &str, topic: &str, partitions: &[i32], to: ResetTo, dry_run: bool) -> Result<BTreeMap<i32, i64>> {
        use crate::KafkaBackend;
        let t = self.topics(&[topic.to_string()]).await?.pop().ok_or_else(|| Error::NotFound(format!("topic {topic}")))?;
        let bounds: BTreeMap<i32, (i64, i64)> =
            t.partitions.iter().filter(|p| partitions.is_empty() || partitions.contains(&p.id)).filter_map(|p| Some((p.id, (p.start_offset?, p.end_offset?)))).collect();
        if let Some(missing) = partitions.iter().find(|p| !bounds.contains_key(p)) {
            return Err(Error::Invalid(format!("{topic} has no readable partition {missing}")));
        }
        let share = self.is_share(group).await?;
        let mut target = BTreeMap::new();
        match to {
            ResetTo::Earliest => target.extend(bounds.iter().map(|(p, (start, _))| (*p, *start))),
            ResetTo::Latest => target.extend(bounds.iter().map(|(p, (_, end))| (*p, *end))),
            ResetTo::Offset(o) => target.extend(bounds.iter().map(|(p, (start, end))| (*p, o.clamp(*start, *end)))),
            ResetTo::Timestamp(ts) => {
                // Asked through a consumer: the admin client retries "no record that new" until it times out.
                let consumer = self.kafka.consumer_without_group().build().await?;
                let tps: Vec<(&str, i32)> = bounds.keys().map(|p| (topic, *p)).collect();
                let found = consumer.offsets_for_times(&tps, ts).await;
                consumer.close().await?;
                let found: HashMap<i32, i64> = found.into_iter().filter_map(|((_, p), o)| Some((p, o.ok().filter(|o| *o >= 0)?))).collect();
                target.extend(bounds.iter().map(|(p, (_, end))| (*p, found.get(p).copied().unwrap_or(*end))));
            }
            ResetTo::Shift(n) => {
                let committed: Vec<(String, i32, Option<i64>)> = if share {
                    self.share_offsets(group).await?.into_iter().map(|o| (o.topic, o.partition, o.offset)).collect()
                } else {
                    let by_tp = self.admin.list_consumer_group_offsets(group, Default::default()).await.map_err(refused)?;
                    by_tp.into_iter().map(|(tp, r)| (tp.topic, tp.partition, r.ok().and_then(|o| o.offset))).collect()
                };
                for (t, p, o) in committed {
                    if let (true, Some((start, end)), Some(o)) = (t == topic, bounds.get(&p), o) {
                        target.insert(p, o.saturating_add(n).clamp(*start, *end));
                    }
                }
            }
        }
        if target.is_empty() {
            return Err(Error::Invalid("no partition to reset".into()));
        }
        if dry_run {
            return Ok(target);
        }
        let offsets = target.iter().map(|(p, o)| (TopicPartition::new(topic, *p), *o));
        if share {
            all(self.admin.alter_share_group_offsets(group, offsets, Default::default()).await.map_err(refused)?)?;
        } else {
            all(self.admin.alter_consumer_group_offsets(group, offsets, Default::default()).await.map_err(refused)?)?;
        }
        Ok(target)
    }

    async fn delete_group_offsets(&self, group: &str, topic: &str) -> Result<()> {
        if self.is_share(group).await? {
            return all(self.admin.delete_share_group_offsets(group, [topic], Default::default()).await.map_err(refused)?).map(drop);
        }
        let committed = self.admin.list_consumer_group_offsets(group, Default::default()).await.map_err(refused)?;
        let tps: Vec<TopicPartition> = committed.into_keys().filter(|tp| tp.topic == topic).collect();
        if tps.is_empty() {
            return Err(Error::NotFound(format!("offsets of {group} for {topic}")));
        }
        all(self.admin.delete_consumer_group_offsets(group, tps, Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn delete_group(&self, id: &str) -> Result<()> {
        all(self.admin.delete_consumer_groups([id], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn share_lag_times(&self) -> Result<HashMap<String, ShareLagTimes>> {
        self.read_share_lag_times().await
    }

    async fn group_lags(&self) -> Result<HashMap<String, GroupLag>> {
        use crate::KafkaBackend;
        let groups = self.groups().await?;
        let lag = async |g: crate::model::Group| {
            let per_tp: Vec<(String, Option<i64>)> = if g.group_type.as_deref() == Some("share") {
                self.share_offsets(&g.id).await.into_iter().flatten().map(|o| (o.topic, o.lag)).collect()
            } else {
                let r = self.admin.consumer_group_lag(&g.id, Default::default()).await;
                r.into_iter().flatten().filter_map(|(tp, l)| Some((tp.topic, l.ok()?.lag))).collect()
            };
            let mut out = GroupLag::default();
            for (topic, lag) in per_tp {
                let lag = lag.unwrap_or(0).max(0);
                out.lag += lag;
                *out.topics.entry(topic).or_default() += lag;
            }
            (g.id, out)
        };
        Ok(stream::iter(groups).map(lag).buffer_unordered(LAG_CONCURRENCY).collect().await)
    }

    async fn acls(&self) -> Result<Vec<Acl>> {
        let name = |d: &dyn std::fmt::Debug| upper_snake(&format!("{d:?}"));
        let mut acls: Vec<Acl> = self
            .admin
            .describe_acls(AclFilter::all(), Default::default())
            .await
            .map_err(refused)?
            .into_iter()
            .map(|b| Acl {
                resource_type: name(&b.resource_type),
                pattern_type: name(&b.pattern_type),
                operation: name(&b.operation),
                permission: name(&b.permission_type),
                resource_name: b.resource_name,
                principal: b.principal,
                host: b.host,
            })
            .collect();
        acls.sort_by(|a, b| (&a.principal, &a.resource_type, &a.resource_name, &a.operation).cmp(&(&b.principal, &b.resource_type, &b.resource_name, &b.operation)));
        Ok(acls)
    }

    async fn create_acl(&self, acl: Acl) -> Result<()> {
        all(self.admin.create_acls(vec![binding(&acl)?], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn delete_acl(&self, acl: Acl) -> Result<usize> {
        let b = binding(&acl)?;
        let filter =
            AclFilter::for_resource(b.resource_type, b.resource_name).pattern_type(b.pattern_type).principal(b.principal).host(b.host).operation(b.operation).permission_type(b.permission_type);
        let results = all(self.admin.delete_acls(vec![filter], Default::default()).await.map_err(refused)?)?;
        let mut deleted = 0;
        for (_, r) in results {
            if let Some((_, e)) = r.failed.into_iter().next() {
                return Err(refused(e));
            }
            deleted += r.deleted.len();
        }
        Ok(deleted)
    }

    async fn scram_users(&self) -> Result<Vec<ScramUser>> {
        let users = self.admin.describe_user_scram_credentials(None, Default::default()).await.map_err(refused)?;
        let mut users: Vec<ScramUser> = users
            .into_iter()
            .filter_map(|(name, r)| Some((name, r.ok()?)))
            .map(|(name, c)| ScramUser { name, credentials: c.into_iter().map(|c| ScramCredential { mechanism: c.mechanism.mechanism_name().into(), iterations: c.iterations }).collect() })
            .collect();
        users.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(users)
    }

    async fn upsert_scram(&self, user: &str, mech: &str, password: &str, iterations: i32) -> Result<()> {
        let m = mechanism(mech)?;
        let rounds = u32::try_from(iterations).ok().filter(|n| (4096..=1_000_000).contains(n)).ok_or_else(|| Error::Invalid("iterations must be between 4096 and 1000000".into()))?;
        // UTF-8 as it is, without SASLprep: what Kafka's own ScramFormatter and its clients hash.
        if password.is_empty() {
            return Err(Error::Invalid("password must not be empty".into()));
        }
        let mut salt = vec![0u8; 32];
        getrandom::fill(&mut salt).map_err(|e| Error::Invalid(e.to_string()))?;
        // Up to a million rounds: off the async workers.
        let (password, seed) = (password.to_string(), salt.clone());
        let hash = move || salted_password(m, &password, &seed, rounds);
        let salted = tokio::task::spawn_blocking(hash).await.map_err(|e| Error::Invalid(e.to_string()))??;
        let up = ScramCredentialUpsertion { name: user.into(), mechanism: m, iterations, salt: salt.into(), salted_password: salted.into() };
        all(self.admin.alter_user_scram_credentials(vec![], vec![up], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn delete_scram(&self, user: &str, mech: &str) -> Result<()> {
        let del = ScramCredentialDeletion { name: user.into(), mechanism: mechanism(mech)? };
        all(self.admin.alter_user_scram_credentials(vec![del], vec![], Default::default()).await.map_err(refused)?).map(drop)
    }

    async fn quotas(&self) -> Result<Vec<Quota>> {
        let found = self.admin.describe_client_quotas(ClientQuotaFilter::all(), Default::default()).await.map_err(refused)?;
        let mut quotas: Vec<Quota> = found.into_iter().map(|(e, v)| Quota { entity: e.0, values: v.into_iter().collect() }).collect();
        quotas.sort_by(|a, b| a.entity.cmp(&b.entity));
        Ok(quotas)
    }

    async fn transactions(&self) -> Result<Vec<Transaction>> {
        let by_broker = all(self.admin.list_transactions(Default::default()).await.map_err(refused)?)?;
        let mut list: Vec<Transaction> = by_broker
            .into_iter()
            .flat_map(|(broker, found)| found.into_iter().map(move |t| Transaction { id: t.transactional_id, producer_id: t.producer_id, state: t.state, coordinator: broker }))
            .collect();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(list)
    }

    async fn transaction(&self, id: &str) -> Result<TransactionDetail> {
        let found = self.admin.describe_transactions([id], Default::default()).await.map_err(refused)?.remove(id);
        let d = match found.ok_or_else(|| Error::NotFound(format!("transaction {id}")))? {
            Err(KrafkaError::Broker { code: krafka::error::ErrorCode::TransactionalIdNotFound, .. }) => return Err(Error::NotFound(format!("transaction {id}"))),
            other => other.map_err(refused)?,
        };
        let mut partitions: Vec<TransactionPartition> = d.partitions.into_iter().map(|p| TransactionPartition { topic: p.topic, partition: p.partition }).collect();
        partitions.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
        Ok(TransactionDetail {
            id: id.into(),
            state: d.state,
            producer_id: d.producer_id,
            producer_epoch: d.producer_epoch,
            timeout_ms: d.timeout.as_millis() as u64,
            started: (d.start_time_ms >= 0).then_some(d.start_time_ms),
            partitions,
        })
    }

    async fn alter_quota(&self, c: QuotaChange) -> Result<()> {
        let alteration = ClientQuotaAlteration::new(ClientQuotaEntity(c.entity), c.values.into_iter().collect());
        all(self.admin.alter_client_quotas(vec![alteration], Default::default()).await.map_err(refused)?).map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Password, salt and rounds of RFC 7677's example; the hashes are from Python's hashlib.
    #[test]
    fn salts_passwords_as_scram_does() {
        let salt = [91, 109, 153, 104, 157, 18, 53, 142, 236, 160, 75, 20, 18, 54, 250, 129];
        let hex = |m| salted_password(m, "pencil", &salt, 4096).unwrap().iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(hex(ScramMechanism::Sha256), "c4a49510323ab4f952cac1fa99441939e78ea74d6be81ddf7096e87513dc615d");
        assert_eq!(hex(ScramMechanism::Sha512), "f16efe1be67f1d09502ebd5ed9262fddffba5a377ab4f0b687e5ed5ba0f50686b8a4ae166476da8ab3b951d2fa9238b63998f45461bc33a464814949cec9631d");
    }

    #[test]
    fn acl_names_round_trip() {
        assert_eq!(upper_snake("DescribeConfigs"), "DESCRIBE_CONFIGS");
        let acl = Acl {
            resource_type: "TOPIC".into(),
            resource_name: "orders".into(),
            pattern_type: "PREFIXED".into(),
            principal: "User:amy".into(),
            host: "*".into(),
            operation: "DESCRIBE_CONFIGS".into(),
            permission: "ALLOW".into(),
        };
        let b = binding(&acl).unwrap();
        assert_eq!((b.operation, b.pattern_type, b.permission_type), (AclOperation::DescribeConfigs, AclPatternType::Prefixed, AclPermissionType::Allow));
        assert!(binding(&Acl { operation: "FLY".into(), ..acl }).is_err());
    }

    #[test]
    fn reset_target_parses_from_json_shape() {
        let p = |s| serde_json::from_str::<ResetTo>(s).unwrap();
        assert_eq!(p(r#"{"to":"earliest"}"#), ResetTo::Earliest);
        assert_eq!(p(r#"{"to":"shift","value":-5}"#), ResetTo::Shift(-5));
    }
}
