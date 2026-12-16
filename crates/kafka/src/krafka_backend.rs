use std::collections::HashMap;

use krafka::Kafka;
use krafka::admin::{AdminClient, GroupType, OffsetSpec, TopicPartition};
use krafka::error::ProtocolErrorKind;

use krafka::producer::{Producer, Record};
use tokio::sync::OnceCell;
use tokio::sync::mpsc::Sender;

use crate::emit::{self, Span};
use crate::model::*;
use crate::{Error, KafkaBackend, Result};

pub struct KrafkaBackend {
    pub(crate) kafka: Kafka,
    pub(crate) admin: AdminClient,
    throttle: Option<u64>,
    /// Built on the first produce.
    producer: OnceCell<Producer>,
}

impl KrafkaBackend {
    pub async fn connect(bootstrap: &str, security: &crate::Security) -> Result<Self> {
        let auth = security.auth().map_err(Error::Invalid)?;
        let kafka = Kafka::builder(bootstrap).client_id("ottla").security(auth).connect().await?;
        let admin = kafka.admin();
        Ok(Self { kafka, admin, throttle: None, producer: OnceCell::new() })
    }

    /// Caps how many key and value bytes per second each message read fetches; 0 means no cap.
    /// The cap is per read, not shared between them.
    pub fn throttled(mut self, bytes_per_sec: u64) -> Self {
        self.throttle = (bytes_per_sec > 0).then_some(bytes_per_sec);
        self
    }

    async fn offsets(&self, tps: &[TopicPartition], spec: OffsetSpec) -> Result<HashMap<TopicPartition, i64>> {
        let specs = tps.iter().map(|tp| (tp.clone(), spec));
        let listed = self.admin.list_offsets(specs, Default::default()).await?;
        Ok(listed.into_iter().filter_map(|(tp, r)| Some((tp, r.ok()?.offset))).collect())
    }

    pub(crate) async fn is_share(&self, id: &str) -> Result<bool> {
        Ok(self.groups().await?.iter().any(|g| g.id == id && g.group_type.as_deref() == Some("share")))
    }

    /// A share group's partitions. One the coordinator could not answer for is there with nothing known.
    pub(crate) async fn share_partitions(&self, id: &str) -> Result<Vec<SharePartition>> {
        let by_tp = self.admin.describe_share_group_offsets(id, Default::default()).await?;
        let mut names: Vec<String> = by_tp.keys().map(|tp| tp.topic.clone()).collect();
        names.sort_unstable();
        names.dedup();
        let logs: HashMap<(String, i32), (Option<i64>, Option<i64>)> =
            self.topics(&names).await?.into_iter().flat_map(|t| t.partitions.into_iter().map(move |p| ((t.name.clone(), p.id), (p.start_offset, p.end_offset)))).collect();
        let parts = by_tp.into_iter().map(|(tp, r)| {
            let offset = r.ok();
            let (log_start, end) = offset.as_ref().and_then(|_| logs.get(&(tp.topic.clone(), tp.partition)).copied()).unwrap_or_default();
            SharePartition {
                answered: offset.is_some(),
                start: offset.as_ref().map(|o| o.start_offset).filter(|o| *o >= 0),
                broker_lag: offset.and_then(|o| o.lag),
                log_start,
                end,
                topic: tp.topic,
                partition: tp.partition,
            }
        });
        Ok(parts.collect())
    }

    /// The same as rows: `offset` is the SPSO, absent until the partition is first read.
    pub(crate) async fn share_offsets(&self, id: &str) -> Result<Vec<GroupOffset>> {
        let parts = self.share_partitions(id).await?.into_iter().filter(|p| p.answered);
        Ok(parts.map(|p| GroupOffset { member_id: None, offset: p.start, end_offset: p.end, lag: p.lag(), topic: p.topic, partition: p.partition }).collect())
    }
}

/// Where a share group stands on one partition.
pub(crate) struct SharePartition {
    pub topic: String,
    pub partition: i32,
    /// False when the coordinator refused this partition; nothing else is known then.
    pub answered: bool,
    /// The share-partition start offset (SPSO), absent until the partition is first read.
    pub start: Option<i64>,
    pub broker_lag: Option<i64>,
    pub log_start: Option<i64>,
    pub end: Option<i64>,
}

impl SharePartition {
    /// Brokers before 4.3 report no lag; there it is end − start.
    pub fn lag(&self) -> Option<i64> {
        self.broker_lag.or_else(|| Some((self.end? - self.start?).max(0)))
    }
}

fn share_member(m: krafka::admin::ShareGroupMember) -> GroupMember {
    let mut assignments: Vec<Assignment> = m
        .assignment
        .into_iter()
        .map(|mut a| {
            a.partitions.sort_unstable();
            Assignment { topic: a.topic_name, partitions: a.partitions }
        })
        .collect();
    assignments.sort_by(|a, b| a.topic.cmp(&b.topic));
    GroupMember { member_id: m.member_id, client_id: m.client_id, host: m.client_host, instance_id: None, assignments, tasks: None }
}

#[async_trait::async_trait]
impl KafkaBackend for KrafkaBackend {
    async fn cluster(&self) -> Result<Cluster> {
        let c = self.admin.describe_cluster(Default::default()).await?;
        let mut brokers: Vec<Broker> = c.brokers.into_iter().map(|b| Broker { id: b.id, host: b.host, port: b.port, rack: b.rack }).collect();
        brokers.sort_by_key(|b| b.id);
        Ok(Cluster { cluster_id: c.cluster_id, controller_id: c.controller_id, brokers })
    }

    async fn topic_names(&self) -> Result<Vec<String>> {
        Ok(self.admin.list_topics(Default::default()).await?)
    }

    async fn topics(&self, names: &[String]) -> Result<Vec<Topic>> {
        if names.is_empty() {
            return Ok(vec![]);
        }
        let described = self.admin.describe_topics(names, Default::default()).await?;
        let descs: Vec<_> = described.into_values().filter_map(|r| r.ok()).collect();
        let tps: Vec<TopicPartition> = descs.iter().flat_map(|d| d.partitions.iter().map(|p| TopicPartition::new(d.name.clone(), p.partition))).collect();
        let (start, end) = tokio::try_join!(self.offsets(&tps, OffsetSpec::Earliest), self.offsets(&tps, OffsetSpec::Latest))?;
        let mut topics: Vec<Topic> = descs
            .into_iter()
            .map(|d| {
                let mut partitions: Vec<Partition> = d
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let tp = TopicPartition::new(d.name.clone(), p.partition);
                        Partition { id: p.partition, leader: p.leader, replicas: p.replicas, isr: p.isr, start_offset: start.get(&tp).copied(), end_offset: end.get(&tp).copied() }
                    })
                    .collect();
                partitions.sort_by_key(|p| p.id);
                Topic { name: d.name, internal: d.is_internal, partitions }
            })
            .collect();
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(topics)
    }

    async fn groups(&self) -> Result<Vec<Group>> {
        let by_broker = self.admin.list_consumer_groups(Default::default()).await?;
        let mut groups: Vec<Group> = by_broker
            .into_iter()
            .filter_map(|(broker, r)| Some((broker, r.ok()?)))
            .flat_map(|(broker, gs)| {
                gs.into_iter().map(move |g| Group {
                    id: g.group_id,
                    group_type: g.group_type.map(|t| match t {
                        GroupType::Classic => "classic".into(),
                        GroupType::Consumer => "consumer".into(),
                        GroupType::Unknown(s) => s,
                        other => format!("{other:?}").to_lowercase(),
                    }),
                    state: g.state,
                    coordinator: broker,
                })
            })
            .collect();
        groups.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(groups)
    }

    async fn group(&self, id: &str) -> Result<GroupDetail> {
        let not_found = || Error::NotFound(format!("group {id}"));
        let group = self.groups().await?.into_iter().find(|g| g.id == id).ok_or_else(not_found)?;
        let share = group.group_type.as_deref() == Some("share");

        let (mut assignor, mut members, mut members_known, mut topology) = (None, vec![], true, None);
        if group.group_type.as_deref() == Some("streams") {
            let d = self.admin.describe_streams_groups([id], Default::default()).await?.remove(id).ok_or_else(not_found)??;
            (topology, members) = crate::streams::detail(d);
        } else if share {
            match self.admin.describe_share_groups([id], Default::default()).await?.remove(id).ok_or_else(not_found)? {
                Ok(d) => {
                    assignor = Some(d.assignor_name);
                    members = d.members.into_iter().map(share_member).collect();
                    members.sort_by(|a, b| (&a.client_id, &a.member_id).cmp(&(&b.client_id, &b.member_id)));
                }
                // The coordinator does not speak ShareGroupDescribe v1 (4.0's early access).
                Err(e) if e.protocol_error_kind() == Some(ProtocolErrorKind::UnknownApiVersion) => members_known = false,
                Err(e) => return Err(e.into()),
            }
        } else {
            let d = self.admin.describe_consumer_groups([id], Default::default()).await?.remove(id).ok_or_else(not_found)??;
            assignor = d.assignor;
            members = d
                .members
                .into_iter()
                .map(|m| GroupMember {
                    member_id: m.member_id,
                    client_id: m.client_id,
                    host: m.client_host,
                    instance_id: m.instance_id,
                    assignments: m.assignment.unwrap_or_default().into_iter().map(|a| Assignment { topic: a.topic_name, partitions: a.partitions }).collect(),
                    tasks: None,
                })
                .collect();
        }
        let owner: HashMap<(&str, i32), &str> =
            members.iter().flat_map(|m| m.assignments.iter().flat_map(move |a| a.partitions.iter().map(move |p| ((a.topic.as_str(), *p), m.member_id.as_str())))).collect();
        let member_of = |tp: &TopicPartition| owner.get(&(tp.topic.as_str(), tp.partition)).map(|s| s.to_string());

        let mut offsets: Vec<GroupOffset> = if share {
            // Several members can hold one share partition, so no single owner is named.
            self.share_offsets(id).await?
        } else {
            let by_tp = self.admin.consumer_group_lag(id, Default::default()).await?;
            by_tp
                .into_iter()
                .filter_map(|(tp, r)| Some((tp, r.ok()?)))
                .map(|(tp, l)| GroupOffset { member_id: member_of(&tp), offset: l.committed_offset, end_offset: Some(l.end_offset), lag: l.lag, topic: tp.topic, partition: tp.partition })
                .collect()
        };
        offsets.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
        Ok(GroupDetail { group, assignor, members_known, members, offsets, topology })
    }

    async fn messages(&self, topic: &str, q: MessageQuery, tx: Sender<MessageEvent>) -> Result<()> {
        let t = self.topics(&[topic.to_string()]).await?.pop().ok_or_else(|| Error::NotFound(format!("topic {topic}")))?;
        let bounds: Vec<(i32, i64, i64)> =
            t.partitions.iter().filter(|p| q.partitions.is_empty() || q.partitions.contains(&p.id)).filter_map(|p| Some((p.id, p.start_offset?, p.end_offset?))).collect();
        let consumer = self.kafka.consumer_without_group().build().await?;
        // Asked through the consumer: the admin client retries "no record that new" until it times out.
        // Partitions with no record that new are left out.
        let tps: Vec<(&str, i32)> = bounds.iter().map(|(p, ..)| (topic, *p)).collect();
        let by_time = async |ts: Option<i64>| -> HashMap<i32, i64> {
            let Some(ts) = ts else { return HashMap::new() };
            let found = consumer.offsets_for_times(&tps, ts).await;
            found.into_iter().filter_map(|((_, p), o)| Some((p, o.ok().filter(|o| *o >= 0)?))).collect()
        };
        let seek_time = by_time(match q.seek {
            Some(Seek::Timestamp(ts)) => Some(ts),
            _ => None,
        })
        .await;
        let until_time = by_time(match q.until {
            Some(Until::Timestamp(ts)) if q.mode != Mode::Tailing => Some(ts),
            _ => None,
        })
        .await;
        let spans = bounds
            .into_iter()
            .map(|(p, start, end)| {
                let (start, end) = match (q.until, q.mode) {
                    (None, _) | (_, Mode::Tailing) => (start, end),
                    (Some(until), mode) => {
                        let bound = match until {
                            Until::Offset(o) => o.saturating_add((mode == Mode::Forward) as i64),
                            Until::Timestamp(_) => until_time.get(&p).copied().unwrap_or(end),
                        }
                        .clamp(start, end);
                        if mode == Mode::Forward { (start, bound) } else { (bound, end) }
                    }
                };
                let at = match &q.seek {
                    None if q.mode == Mode::Forward => start,
                    None => end,
                    Some(Seek::Offset(o)) => o.saturating_add((q.mode == Mode::Backward) as i64),
                    // No record that new: nothing ahead, everything behind.
                    Some(Seek::Timestamp(_)) => seek_time.get(&p).copied().unwrap_or(end),
                    Some(Seek::Cursor(c)) => c.get(&p).copied().unwrap_or(if q.mode == Mode::Backward { start } else { end }),
                };
                (p, Span { start, end, at: at.clamp(start, end) })
            })
            .collect();

        let result = emit::run(&consumer, topic, spans, &q, self.throttle, &tx).await;
        consumer.close().await?;
        result
    }

    async fn message(&self, topic: &str, partition: i32, offset: i64, decode: &Decoders) -> Result<Message> {
        let consumer = self.kafka.consumer_without_group().build().await?;
        let result = emit::one(&consumer, topic, partition, offset, decode).await;
        consumer.close().await?;
        result?.ok_or_else(|| Error::NotFound(format!("message {topic}-{partition}@{offset}")))
    }

    async fn produce(&self, topic: &str, r: ProduceRecord) -> Result<Produced> {
        // One record at a time, on demand: nothing to gain from waiting for a batch.
        let producer = self.producer.get_or_try_init(|| self.kafka.producer().linger(std::time::Duration::ZERO).build()).await?;
        let mut record = match r.value {
            Some(v) => Record::new(topic, v),
            None => Record::new(topic, Vec::new()).without_value(),
        };
        if let Some(k) = r.key {
            record = record.key(k);
        }
        if let Some(p) = r.partition {
            record = record.partition(p);
        }
        if let Some(t) = r.timestamp {
            record = record.timestamp(t);
        }
        for (k, v) in r.headers {
            record = match v {
                Some(v) => record.header(k, v),
                None => record.null_header(k),
            };
        }
        let m = producer.send(record).await?;
        Ok(Produced { partition: m.partition, offset: m.offset, timestamp: m.timestamp })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use krafka::testing::FakeBroker;
    use tokio::sync::mpsc;

    use super::*;

    const TOPIC: &str = "t";

    /// Two partitions; partition `p` holds values `p-0..p-n` with timestamps 1000, 1001, ...
    async fn seeded(per_partition: &[usize]) -> (FakeBroker, KrafkaBackend) {
        let broker = FakeBroker::start().await.unwrap();
        broker.create_topic(TOPIC, per_partition.len() as i32);
        let backend = KrafkaBackend::connect(&broker.bootstrap_servers(), &Default::default()).await.unwrap();
        let producer = backend.kafka.producer().build().await.unwrap();
        for (p, n) in per_partition.iter().enumerate() {
            for i in 0..*n {
                let r = Record::new(TOPIC, format!("{p}-{i}")).partition(p as i32).timestamp(1000 + i as i64);
                let _ = producer.send(r).await.unwrap();
            }
        }
        producer.close().await.unwrap();
        (broker, backend)
    }

    fn query(mode: Mode, seek: Option<Seek>, limit: usize) -> MessageQuery {
        MessageQuery { mode, partitions: vec![], seek, until: None, limit, filter: None, decode: Decoders::default(), full: false }
    }

    /// Values in arrival order, and the closing event.
    async fn read(b: &KrafkaBackend, q: MessageQuery) -> (Vec<String>, Done) {
        let (tx, mut rx) = mpsc::channel(4);
        let (r, out) = tokio::join!(b.messages(TOPIC, q, tx), async {
            let mut values = vec![];
            while let Some(e) = rx.recv().await {
                match e {
                    MessageEvent::Message(m) => values.push(m.value.unwrap()),
                    MessageEvent::Progress { .. } => {}
                    MessageEvent::Done(d) => return (values, d),
                    MessageEvent::Error(e) => panic!("{e}"),
                }
            }
            panic!("no done event")
        });
        r.unwrap();
        out
    }

    /// Follows cursors to the end, returning every value seen.
    async fn all_pages(b: &KrafkaBackend, mode: Mode, limit: usize) -> Vec<String> {
        let (mut all, mut seek) = (vec![], None);
        loop {
            let (values, done) = read(b, query(mode, seek, limit)).await;
            assert!(values.len() <= limit);
            all.extend(values);
            if !done.more {
                return all;
            }
            seek = Some(Seek::Cursor(done.cursor.into_iter().collect()));
        }
    }

    fn sorted(mut v: Vec<String>) -> Vec<String> {
        v.sort();
        v
    }

    #[tokio::test]
    async fn backward_returns_newest_first_and_pages_to_the_start() {
        let (_broker, b) = seeded(&[5, 2]).await;
        let (values, done) = read(&b, query(Mode::Backward, None, 4)).await;
        assert_eq!(sorted(values), ["0-3", "0-4", "1-0", "1-1"]);
        assert_eq!(done.cursor, BTreeMap::from([(0, 3), (1, 0)]));
        assert!(done.more);

        let all = all_pages(&b, Mode::Backward, 3).await;
        assert_eq!(all.len(), 7);
        assert_eq!(sorted(all), ["0-0", "0-1", "0-2", "0-3", "0-4", "1-0", "1-1"]);
    }

    #[tokio::test]
    async fn forward_pages_every_record_once() {
        let (_broker, b) = seeded(&[5, 2]).await;
        let all = all_pages(&b, Mode::Forward, 3).await;
        assert_eq!(all.len(), 7);
        assert_eq!(sorted(all), ["0-0", "0-1", "0-2", "0-3", "0-4", "1-0", "1-1"]);
    }

    #[tokio::test]
    async fn seeks_by_offset_and_timestamp() {
        let (_broker, b) = seeded(&[5]).await;
        let b = &b;
        let values = |mode, seek| async move { read(b, query(mode, Some(seek), 2)).await.0 };
        assert_eq!(values(Mode::Forward, Seek::Offset(3)).await, ["0-3", "0-4"]);
        assert_eq!(values(Mode::Backward, Seek::Offset(3)).await, ["0-3", "0-2"]);
        assert_eq!(values(Mode::Forward, Seek::Timestamp(1002)).await, ["0-2", "0-3"]);
        assert_eq!(values(Mode::Backward, Seek::Timestamp(1002)).await, ["0-1", "0-0"]);
        // Nothing is that new: forward finds nothing, backward starts from the end.
        assert!(values(Mode::Forward, Seek::Timestamp(9999)).await.is_empty());
        assert_eq!(values(Mode::Backward, Seek::Timestamp(9999)).await, ["0-4", "0-3"]);
    }

    #[tokio::test]
    async fn until_bounds_both_directions() {
        let (_broker, b) = seeded(&[5]).await;
        let b = &b;
        let values = |mode, seek, until| async move { read(b, MessageQuery { until: Some(until), ..query(mode, seek, 10) }).await.0 };
        assert_eq!(values(Mode::Forward, None, Until::Offset(2)).await, ["0-0", "0-1", "0-2"]);
        assert_eq!(values(Mode::Backward, None, Until::Offset(3)).await, ["0-4", "0-3"]);
        // The same time range [1001, 1003) from either side.
        assert_eq!(values(Mode::Forward, Some(Seek::Timestamp(1001)), Until::Timestamp(1003)).await, ["0-1", "0-2"]);
        assert_eq!(values(Mode::Backward, Some(Seek::Timestamp(1003)), Until::Timestamp(1001)).await, ["0-2", "0-1"]);
        // Nothing is that new: forward is unbounded, backward has nothing to read.
        assert_eq!(values(Mode::Forward, None, Until::Timestamp(9999)).await.len(), 5);
        assert!(values(Mode::Backward, None, Until::Timestamp(9999)).await.is_empty());
        // A bound outside the partition reads nothing.
        assert!(values(Mode::Backward, None, Until::Offset(7)).await.is_empty());

        // Paging stops at the bound, not at the partition end.
        let page = |seek| read(b, MessageQuery { until: Some(Until::Offset(2)), ..query(Mode::Forward, seek, 2) });
        let (first, done) = page(None).await;
        assert_eq!((first, done.more), (vec!["0-0".to_string(), "0-1".to_string()], true));
        let (second, done) = page(Some(Seek::Cursor(done.cursor.into_iter().collect()))).await;
        assert_eq!((second, done.more), (vec!["0-2".to_string()], false));
    }

    #[tokio::test]
    async fn filter_limits_matches_and_pages_without_loss() {
        let (_broker, b) = seeded(&[9, 4]).await;
        // Keeps even-numbered values: 0-0, 0-2, ... and 1-0, 1-2.
        let even: RecordFilter = std::sync::Arc::new(|r| (r.value.unwrap().last().unwrap() - b'0').is_multiple_of(2));
        let expected = ["0-0", "0-2", "0-4", "0-6", "0-8", "1-0", "1-2"];
        for mode in [Mode::Backward, Mode::Forward] {
            let (mut all, mut seek, mut scanned) = (vec![], None, 0);
            loop {
                let q = MessageQuery { filter: Some(even.clone()), ..query(mode, seek, 2) };
                let (values, done) = read(&b, q).await;
                assert!(values.len() <= 2);
                all.extend(values);
                scanned += done.scanned;
                if !done.more {
                    break;
                }
                seek = Some(Seek::Cursor(done.cursor.into_iter().collect()));
            }
            assert_eq!(sorted(all), expected, "{mode:?}");
            assert_eq!(scanned, 13, "{mode:?} reads each record once");
        }
    }

    #[tokio::test]
    async fn empty_topic_is_done_at_once() {
        let (_broker, b) = seeded(&[0, 0]).await;
        let (values, done) = read(&b, query(Mode::Backward, None, 10)).await;
        assert!(values.is_empty() && !done.more && !done.partial);
    }

    #[tokio::test]
    async fn tailing_delivers_new_records_until_the_receiver_drops() {
        let (_broker, b) = seeded(&[3]).await;
        let (tx, mut rx) = mpsc::channel(4);
        let producer = b.kafka.producer().build().await.unwrap();
        let reader = b.messages(TOPIC, query(Mode::Tailing, None, 1), tx);
        let test = async {
            // Existing records are skipped, so nothing arrives until something is produced.
            assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv()).await.is_err());
            let _ = producer.send(Record::new(TOPIC, "new").partition(0)).await.unwrap();
            let Some(MessageEvent::Message(m)) = rx.recv().await else { panic!("expected a message") };
            assert_eq!((m.offset, m.value.as_deref()), (3, Some("new")));
            drop(rx);
        };
        let (r, ()) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(reader, test) }).await.expect("reader stops");
        r.unwrap();
    }

    #[tokio::test]
    async fn decoders_render_and_fall_back_to_text() {
        let (_broker, b) = seeded(&[1]).await;
        let producer = b.kafka.producer().build().await.unwrap();
        let _ = producer.send(Record::new(TOPIC, 42i64.to_be_bytes().to_vec()).partition(0)).await.unwrap();
        let int64: Decoder = std::sync::Arc::new(|b, _| Some(i64::from_be_bytes(b.try_into().ok()?).to_string()));
        let decode = Decoders { key: Some(int64.clone()), value: Some(int64) };

        let (values, _) = read(&b, MessageQuery { decode: decode.clone(), ..query(Mode::Backward, None, 2) }).await;
        assert_eq!(values, ["42", "0-0"]);
        // A null key is not a failed decode.
        assert!(!b.message(TOPIC, 0, 1, &decode).await.unwrap().fallback);
        assert!(b.message(TOPIC, 0, 0, &decode).await.unwrap().fallback);
    }

    #[tokio::test]
    async fn decoders_see_whole_bytes_and_their_text_is_cut() {
        let (_broker, b) = seeded(&[1]).await;
        let producer = b.kafka.producer().build().await.unwrap();
        let _ = producer.send(Record::new(TOPIC, "x".repeat(5000)).partition(0)).await.unwrap();
        let read_one = async |d: Decoder| {
            let (tx, mut rx) = tokio::sync::mpsc::channel(8);
            b.messages(TOPIC, MessageQuery { decode: Decoders { key: None, value: Some(d) }, ..query(Mode::Backward, None, 1) }, tx).await.unwrap();
            match rx.recv().await {
                Some(MessageEvent::Message(m)) => m,
                e => panic!("{e:?}"),
            }
        };

        let m = read_one(std::sync::Arc::new(|b, _| Some(b.len().to_string()))).await;
        assert_eq!((m.value.as_deref(), m.truncated), (Some("5000"), false));
        let m = read_one(std::sync::Arc::new(|b, _| Some("é".repeat(b.len())))).await;
        assert_eq!((m.value.unwrap().len(), m.truncated), (2048, true));
    }

    #[tokio::test]
    async fn throttle_slows_a_read_to_its_byte_rate() {
        // 10 records of 3 bytes at 100 B/s.
        let (_broker, b) = seeded(&[10]).await;
        let b = b.throttled(100);
        for mode in [Mode::Forward, Mode::Backward] {
            let started = std::time::Instant::now();
            assert_eq!(read(&b, query(mode, None, 100)).await.0.len(), 10);
            assert!(started.elapsed() >= Duration::from_millis(290), "{mode:?}: {:?}", started.elapsed());
        }
    }

    #[tokio::test]
    async fn produces_keys_headers_and_tombstones() {
        let (_broker, b) = seeded(&[0]).await;
        let rec = ProduceRecord { key: Some(b"k".to_vec()), value: Some(b"v".to_vec()), headers: vec![("h".into(), Some(b"x".to_vec())), ("n".into(), None)], ..Default::default() };
        let p = b.produce(TOPIC, rec).await.unwrap();
        assert_eq!((p.partition, p.offset), (0, 0));
        b.produce(TOPIC, ProduceRecord { key: Some(b"k".to_vec()), partition: Some(0), ..Default::default() }).await.unwrap();

        let m = b.message(TOPIC, 0, 0, &Decoders::default()).await.unwrap();
        assert_eq!((m.key.as_deref(), m.value.as_deref()), (Some("k"), Some("v")));
        assert_eq!(m.headers.iter().map(|h| (h.key.as_str(), h.value.as_deref())).collect::<Vec<_>>(), [("h", Some("x")), ("n", None)]);
        assert_eq!(b.message(TOPIC, 0, 1, &Decoders::default()).await.unwrap().value, None);
    }

    #[tokio::test]
    async fn full_reads_skip_the_preview_cut() {
        let (_broker, b) = seeded(&[0]).await;
        b.produce(TOPIC, ProduceRecord { value: Some(vec![b'x'; 5000]), ..Default::default() }).await.unwrap();
        let (values, _) = read(&b, MessageQuery { full: true, ..query(Mode::Forward, None, 1) }).await;
        assert_eq!(values[0].len(), 5000);
    }

    #[tokio::test]
    async fn reads_the_first_timestamp_of_each_range() {
        let (_broker, b) = seeded(&[5, 300, 2]).await;
        let read = b.first_timestamps(TOPIC, [(0, (3, 5)), (1, (0, 300)), (2, (2, 4))].into()).await.unwrap();
        assert_eq!(read.get(&0), Some(&Some(1003)));
        assert_eq!(read.get(&1), Some(&Some(1000)));
        assert_eq!(read.get(&2), None, "a partition that does not get there is left out");
    }

    #[tokio::test]
    async fn fetches_one_record_whole() {
        let (_broker, b) = seeded(&[1]).await;
        let big = "x".repeat(5000);
        let producer = b.kafka.producer().build().await.unwrap();
        let _ = producer.send(Record::new(TOPIC, big.clone()).partition(0).header("h", "v")).await.unwrap();

        let (values, _) = read(&b, query(Mode::Backward, None, 1)).await;
        assert_eq!(values[0].len(), 2048);
        let m = b.message(TOPIC, 0, 1, &Decoders::default()).await.unwrap();
        assert_eq!(m.value.as_deref(), Some(big.as_str()));
        assert_eq!((m.headers[0].key.as_str(), m.headers[0].value.as_deref(), m.truncated), ("h", Some("v"), false));
    }
}
