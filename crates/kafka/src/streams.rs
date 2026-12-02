//! Streams groups (KIP-1071): the broker's description mapped to the group model.

use std::collections::BTreeMap;

use krafka::admin::{DescribedStreamsGroup, StreamsAssignment, StreamsTaskIds};

use crate::model::{Assignment, GroupMember, MemberTasks, Subtopology, Topology};

pub(crate) fn detail(d: DescribedStreamsGroup) -> (Option<Topology>, Vec<GroupMember>) {
    let topology = d.topology.map(|t| Topology {
        epoch: t.epoch,
        subtopologies: t
            .subtopologies
            .unwrap_or_default()
            .into_iter()
            .map(|s| Subtopology {
                id: s.subtopology_id,
                source_topics: s.source_topics,
                repartition_source_topics: s.repartition_source_topics.into_iter().map(|t| t.name).collect(),
                repartition_sink_topics: s.repartition_sink_topics,
                changelog_topics: s.state_changelog_topics.into_iter().map(|t| t.name).collect(),
            })
            .collect(),
    });
    let subtopologies = topology.as_ref().map_or(&[][..], |t| &t.subtopologies);
    let mut members: Vec<GroupMember> = d
        .members
        .into_iter()
        .map(|m| GroupMember {
            assignments: consumed(subtopologies, &ids(&m.assignment.active_tasks)),
            tasks: Some(MemberTasks {
                active: names(&m.assignment.active_tasks),
                standby: names(&m.assignment.standby_tasks),
                warmup: names(&m.assignment.warmup_tasks),
                reconciled: same(&m.assignment, &m.target_assignment),
                topology_epoch: m.topology_epoch,
            }),
            member_id: m.member_id,
            client_id: m.client_id,
            host: m.client_host,
            instance_id: m.instance_id,
        })
        .collect();
    members.sort_by(|a, b| (&a.client_id, &a.member_id).cmp(&(&b.client_id, &b.member_id)));
    (topology, members)
}

/// (subtopology, partition) per task, sorted.
fn ids(tasks: &[StreamsTaskIds]) -> Vec<(&str, i32)> {
    let mut ids: Vec<(&str, i32)> = tasks.iter().flat_map(|t| t.partitions.iter().map(|p| (t.subtopology_id.as_str(), *p))).collect();
    ids.sort_unstable();
    ids
}

fn names(tasks: &[StreamsTaskIds]) -> Vec<String> {
    ids(tasks).into_iter().map(|(s, p)| format!("{s}_{p}")).collect()
}

fn same(a: &StreamsAssignment, b: &StreamsAssignment) -> bool {
    names(&a.active_tasks) == names(&b.active_tasks) && names(&a.standby_tasks) == names(&b.standby_tasks) && names(&a.warmup_tasks) == names(&b.warmup_tasks)
}

/// The topic partitions the active tasks read: task `s_p` reads partition `p` of each source of `s`.
fn consumed(subtopologies: &[Subtopology], active: &[(&str, i32)]) -> Vec<Assignment> {
    let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (id, partition) in active {
        let Some(s) = subtopologies.iter().find(|s| s.id == *id) else { continue };
        for topic in s.source_topics.iter().chain(&s.repartition_source_topics) {
            by_topic.entry(topic).or_default().push(*partition);
        }
    }
    by_topic
        .into_iter()
        .map(|(topic, mut partitions)| {
            partitions.sort_unstable();
            partitions.dedup();
            Assignment { topic: topic.to_string(), partitions }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(id: &str, sources: &[&str], repartition: &[&str]) -> Subtopology {
        let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect();
        Subtopology { id: id.into(), source_topics: v(sources), repartition_source_topics: v(repartition), repartition_sink_topics: vec![], changelog_topics: vec![] }
    }

    #[test]
    fn active_tasks_map_to_source_partitions() {
        let subs = [sub("0", &["in"], &[]), sub("1", &[], &["app-repartition"])];
        let tasks = [("0", 0), ("0", 1), ("1", 0), ("9", 0)];
        let got: Vec<(String, Vec<i32>)> = consumed(&subs, &tasks).into_iter().map(|a| (a.topic, a.partitions)).collect();
        assert_eq!(got, [("app-repartition".to_string(), vec![0]), ("in".to_string(), vec![0, 1])]);
    }
}
