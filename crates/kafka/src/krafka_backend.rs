use std::collections::HashMap;

use krafka::Kafka;
use krafka::admin::{AdminClient, GroupType, OffsetSpec, TopicPartition};

use tokio::sync::mpsc::Sender;

use crate::emit::{self, Span};
use crate::model::*;
use crate::{Error, KafkaBackend, Result};

pub struct KrafkaBackend {
    kafka: Kafka,
    admin: AdminClient,
}

impl KrafkaBackend {
    pub async fn connect(bootstrap: &str) -> Result<Self> {
        let kafka = Kafka::builder(bootstrap).client_id("ottla").connect().await?;
        let admin = kafka.admin();
        Ok(Self { kafka, admin })
    }

    async fn offsets(&self, tps: &[TopicPartition], spec: OffsetSpec) -> Result<HashMap<TopicPartition, i64>> {
        let specs = tps.iter().map(|tp| (tp.clone(), spec));
        let listed = self.admin.list_offsets(specs, Default::default()).await?;
        Ok(listed.into_iter().filter_map(|(tp, r)| Some((tp, r.ok()?.offset))).collect())
    }
}

#[async_trait::async_trait]
impl KafkaBackend for KrafkaBackend {
    async fn cluster(&self) -> Result<Cluster> {
        let c = self.admin.describe_cluster(Default::default()).await?;
        let mut brokers: Vec<Broker> = c
            .brokers
            .into_iter()
            .map(|b| Broker { id: b.id, host: b.host, port: b.port, rack: b.rack })
            .collect();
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
        let tps: Vec<TopicPartition> = descs
            .iter()
            .flat_map(|d| d.partitions.iter().map(|p| TopicPartition::new(d.name.clone(), p.partition)))
            .collect();
        let (start, end) = tokio::try_join!(
            self.offsets(&tps, OffsetSpec::Earliest),
            self.offsets(&tps, OffsetSpec::Latest)
        )?;
        let mut topics: Vec<Topic> = descs
            .into_iter()
            .map(|d| {
                let mut partitions: Vec<Partition> = d
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let tp = TopicPartition::new(d.name.clone(), p.partition);
                        Partition {
                            id: p.partition,
                            leader: p.leader,
                            replicas: p.replicas,
                            isr: p.isr,
                            start_offset: start.get(&tp).copied(),
                            end_offset: end.get(&tp).copied(),
                        }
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

        let (mut assignor, mut members) = (None, vec![]);
        if !share {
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
                    assignments: m
                        .assignment
                        .unwrap_or_default()
                        .into_iter()
                        .map(|a| Assignment { topic: a.topic_name, partitions: a.partitions })
                        .collect(),
                })
                .collect();
        }
        let owner: HashMap<(&str, i32), &str> = members
            .iter()
            .flat_map(|m| m.assignments.iter().flat_map(move |a| a.partitions.iter().map(move |p| ((a.topic.as_str(), *p), m.member_id.as_str()))))
            .collect();
        let member_of = |tp: &TopicPartition| owner.get(&(tp.topic.as_str(), tp.partition)).map(|s| s.to_string());

        let mut offsets: Vec<GroupOffset> = if share {
            let by_tp = self.admin.describe_share_group_offsets(id, Default::default()).await?;
            by_tp
                .into_iter()
                .filter_map(|(tp, r)| Some((tp, r.ok()?)))
                .map(|(tp, o)| GroupOffset {
                    member_id: None,
                    offset: Some(o.start_offset),
                    end_offset: o.lag.map(|lag| o.start_offset + lag),
                    lag: o.lag,
                    topic: tp.topic,
                    partition: tp.partition,
                })
                .collect()
        } else {
            let by_tp = self.admin.consumer_group_lag(id, Default::default()).await?;
            by_tp
                .into_iter()
                .filter_map(|(tp, r)| Some((tp, r.ok()?)))
                .map(|(tp, l)| GroupOffset {
                    member_id: member_of(&tp),
                    offset: l.committed_offset,
                    end_offset: Some(l.end_offset),
                    lag: l.lag,
                    topic: tp.topic,
                    partition: tp.partition,
                })
                .collect()
        };
        offsets.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
        Ok(GroupDetail { group, assignor, members_known: !share, members, offsets })
    }

    async fn messages(&self, topic: &str, q: MessageQuery, tx: Sender<MessageEvent>) -> Result<()> {
        let t = self.topics(&[topic.to_string()]).await?.pop().ok_or_else(|| Error::NotFound(format!("topic {topic}")))?;
        let bounds: Vec<(i32, i64, i64)> = t
            .partitions
            .iter()
            .filter(|p| q.partitions.is_empty() || q.partitions.contains(&p.id))
            .filter_map(|p| Some((p.id, p.start_offset?, p.end_offset?)))
            .collect();
        let by_time = match q.seek {
            Some(Seek::Timestamp(ts)) => {
                let tps: Vec<TopicPartition> = bounds.iter().map(|(p, ..)| TopicPartition::new(topic, *p)).collect();
                self.offsets(&tps, OffsetSpec::Timestamp(ts)).await?
            }
            _ => HashMap::new(),
        };
        let spans = bounds
            .into_iter()
            .map(|(p, start, end)| {
                let at = match &q.seek {
                    None if q.mode == Mode::Forward => start,
                    None => end,
                    Some(Seek::Offset(o)) => o.saturating_add((q.mode == Mode::Backward) as i64),
                    // No record that new: nothing ahead, everything behind.
                    Some(Seek::Timestamp(_)) => by_time.get(&TopicPartition::new(topic, p)).copied().filter(|o| *o >= 0).unwrap_or(end),
                    Some(Seek::Cursor(c)) => c.get(&p).copied().unwrap_or(if q.mode == Mode::Backward { start } else { end }),
                };
                (p, Span { start, end, at: at.clamp(start, end) })
            })
            .collect();

        let consumer = self.kafka.consumer_without_group().build().await?;
        let result = emit::run(&consumer, topic, spans, &q, &tx).await;
        consumer.close().await?;
        result
    }

    async fn message(&self, topic: &str, partition: i32, offset: i64) -> Result<Message> {
        let consumer = self.kafka.consumer_without_group().build().await?;
        let result = emit::one(&consumer, topic, partition, offset).await;
        consumer.close().await?;
        result?.ok_or_else(|| Error::NotFound(format!("message {topic}-{partition}@{offset}")))
    }
}
