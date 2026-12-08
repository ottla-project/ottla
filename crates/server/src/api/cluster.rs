//! Cluster-wide reads, and the operations worked out from them.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use ottla_kafka::admin::*;
use serde::{Deserialize, Serialize};

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

type Done = Result<(), ApiError>;

#[derive(Debug, PartialEq, Serialize, schemars::JsonSchema)]
pub struct PlannedMove {
    topic: String,
    partition: i32,
    current: Vec<i32>,
    replicas: Vec<i32>,
}

/// Places each partition's replicas on `brokers`, moving as few as it can.
///
/// Replicas already on an allowed broker stay; the rest go to the least loaded broker.
/// With `rebalance`, a broker keeps at most its even share of replicas and of preferred leaders,
/// so the load evens out; without it nothing moves that does not have to.
pub(crate) fn plan(parts: Vec<(String, i32, Vec<i32>)>, brokers: &[i32], factor: Option<usize>, rebalance: bool) -> Result<Vec<PlannedMove>, String> {
    let want = |current: &Vec<i32>| factor.unwrap_or(current.len());
    if brokers.is_empty() || parts.iter().any(|(_, _, r)| want(r) > brokers.len() || want(r) == 0) {
        return Err(format!("need between 1 and {} replicas per partition", brokers.len()));
    }
    let share = |total: usize| if rebalance { total.div_ceil(brokers.len()) } else { usize::MAX };
    let (quota, lead_quota) = (share(parts.iter().map(|(_, _, r)| want(r)).sum()), share(parts.len()));
    let mut load: BTreeMap<i32, usize> = brokers.iter().map(|b| (*b, 0)).collect();
    let mut leads = load.clone();
    let mut kept: Vec<Vec<i32>> = vec![];
    for (_, _, current) in &parts {
        let mut k = vec![];
        for b in current {
            if let Some(n) = load.get_mut(b).filter(|n| **n < quota && k.len() < want(current)) {
                *n += 1;
                k.push(*b);
            }
        }
        kept.push(k);
    }
    let mut out = vec![];
    for (mut k, (topic, partition, current)) in kept.into_iter().zip(parts) {
        while k.len() < want(&current) {
            let Some(b) = load.iter().filter(|(b, _)| !k.contains(b)).min_by_key(|(b, n)| (**n, **b)).map(|(b, _)| *b) else { break };
            load.entry(b).and_modify(|n| *n += 1);
            k.push(b);
        }
        // The first replica is the preferred leader; hand it on when this broker already leads its share.
        if leads[&k[0]] >= lead_quota {
            let least = (0..k.len()).min_by_key(|i| leads[&k[*i]]).unwrap_or(0);
            k.swap(0, least);
        }
        leads.entry(k[0]).and_modify(|n| *n += 1);
        out.push(PlannedMove { topic, partition, current, replicas: k });
    }
    Ok(out)
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PlanRequest {
    topics: Vec<String>,
    /// The brokers that may hold replicas; every broker when empty.
    #[serde(default)]
    brokers: Vec<i32>,
    /// Keeps each partition's current count when absent.
    replication_factor: Option<usize>,
    /// Also even out replicas and preferred leaders across the brokers.
    #[serde(default)]
    rebalance: bool,
}

/// A proposal only; nothing changes until it is sent to `PUT .../reassignments`.
pub async fn reassignment_plan(State(s): S, a: Access, Path(c): Path<String>, Json(p): Json<PlanRequest>) -> R<Vec<PlannedMove>> {
    a.cluster(&c)?;
    for t in &p.topics {
        a.check(&c, Resource::Topic, Action::View, t)?;
    }
    let b = s.backend(&c).await?;
    let brokers = if p.brokers.is_empty() { b.cluster().await?.brokers.iter().map(|b| b.id).collect() } else { p.brokers };
    let parts = b.topics(&p.topics).await?.into_iter().flat_map(|t| t.partitions.into_iter().map(move |x| (t.name.clone(), x.id, x.replicas))).collect();
    Ok(Json(plan(parts, &brokers, p.replication_factor, p.rebalance).map_err(ApiError::bad_request)?))
}

pub async fn reassign_all(State(s): S, a: Access, Path(c): Path<String>, Json(moves): Json<Vec<Move>>) -> Done {
    a.cluster(&c)?;
    for m in &moves {
        a.check(&c, Resource::Topic, Action::Edit, &m.topic)?;
    }
    Ok(s.backend(&c).await?.reassign_all(moves).await?)
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ReplicaMove {
    broker: i32,
    topic: String,
    partition: i32,
    /// A log directory of that broker.
    path: String,
}

pub async fn move_replica(State(s): S, a: Access, Path(c): Path<String>, Json(m): Json<ReplicaMove>) -> Done {
    a.check(&c, Resource::Topic, Action::Edit, &m.topic)?;
    Ok(s.backend(&c).await?.move_replica(m.broker, &m.topic, m.partition, &m.path).await?)
}

pub async fn producers(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Vec<ActiveProducer>> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    Ok(Json(s.backend(&c).await?.producers(&name).await?))
}

/// Bytes on disk per topic, over every replica.
pub async fn topic_sizes(State(s): S, a: Access, Path(c): Path<String>) -> R<HashMap<String, i64>> {
    a.cluster(&c)?;
    let mut sizes: HashMap<String, i64> = HashMap::new();
    for r in s.backend(&c).await?.log_dirs().await?.into_iter().flat_map(|d| d.replicas).filter(|r| !r.future) {
        if a.allowed(&c, Resource::Topic, Action::View, &r.topic) {
            *sizes.entry(r.topic).or_default() += r.size;
        }
    }
    Ok(Json(sizes))
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BrokerLoad {
    broker: i32,
    replicas: usize,
    leaders: usize,
    /// Replicas this broker holds without being in sync.
    out_of_sync: usize,
    /// Percent above or below an even share.
    replica_skew: f64,
    leader_skew: f64,
}

/// How evenly replicas and leaders are spread over the brokers.
pub async fn broker_load(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<BrokerLoad>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    let b = s.backend(&c).await?;
    let (cluster, names) = tokio::try_join!(b.cluster(), b.topic_names())?;
    let mut rows: BTreeMap<i32, (usize, usize, usize)> = cluster.brokers.iter().map(|b| (b.id, (0, 0, 0))).collect();
    for p in b.topics(&names).await?.iter().flat_map(|t| &t.partitions) {
        for r in &p.replicas {
            let row = rows.entry(*r).or_default();
            row.0 += 1;
            row.1 += usize::from(p.leader == Some(*r));
            row.2 += usize::from(!p.isr.contains(r));
        }
    }
    let n = rows.len().max(1) as f64;
    let mean = |f: fn(&(usize, usize, usize)) -> usize| rows.values().map(f).sum::<usize>() as f64 / n;
    let (replicas, leaders) = (mean(|r| r.0), mean(|r| r.1));
    let skew = |v: usize, mean: f64| if mean > 0.0 { ((v as f64 - mean) / mean * 1000.0).round() / 10.0 } else { 0.0 };
    Ok(Json(rows.iter().map(|(id, r)| BrokerLoad { broker: *id, replicas: r.0, leaders: r.1, out_of_sync: r.2, replica_skew: skew(r.0, replicas), leader_skew: skew(r.1, leaders) }).collect()))
}

pub async fn quorum(State(s): S, a: Access, Path(c): Path<String>) -> R<Quorum> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.quorum().await?))
}

pub async fn features(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Feature>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.features().await?))
}

/// Deletes the topic and creates it again with the same partitions, replication and own configs.
/// Its records and the offsets groups hold for it are gone.
pub async fn recreate(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> Done {
    a.check(&c, Resource::Topic, Action::Delete, &name)?;
    a.check(&c, Resource::Topic, Action::Create, &name)?;
    let b = s.backend(&c).await?;
    let t = b.topics(std::slice::from_ref(&name)).await?.pop().ok_or_else(|| ApiError::not_found(format!("topic {name}")))?;
    let configs = b.configs(&ConfigTarget::Topic(name.clone())).await?.into_iter().filter(|e| e.source == "topic").filter_map(|e| Some((e.name, e.value?))).collect();
    let topic = NewTopic { name: name.clone(), partitions: t.partitions.len() as i32, replication_factor: t.partitions.first().map_or(1, |p| p.replicas.len()) as i16, configs };
    b.delete_topic(&name).await?;
    // The broker deletes in the background and refuses the name until it is done.
    let mut tries = 0;
    loop {
        match b.create_topic(topic.clone()).await {
            Err(ottla_kafka::Error::Invalid(m)) if tries < 60 && m.to_lowercase().contains("exist") => tries += 1,
            r => return Ok(r?),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(replicas: &[&[i32]]) -> Vec<(String, i32, Vec<i32>)> {
        replicas.iter().enumerate().map(|(i, r)| ("t".to_string(), i as i32, r.to_vec())).collect()
    }

    fn placed(p: &[PlannedMove]) -> Vec<Vec<i32>> {
        p.iter().map(|m| m.replicas.clone()).collect()
    }

    #[test]
    fn a_factor_change_moves_only_what_it_must() {
        let up = plan(parts(&[&[1], &[2], &[1]]), &[1, 2, 3], Some(2), false).unwrap();
        assert_eq!(placed(&up), [[1, 3], [2, 3], [1, 2]]);
        let down = plan(parts(&[&[1, 2, 3], &[3, 1, 2]]), &[1, 2, 3], Some(1), false).unwrap();
        assert_eq!(placed(&down), [[1], [3]]);
        assert!(plan(parts(&[&[1]]), &[1, 2], Some(3), false).is_err());
    }

    #[test]
    fn leaving_a_broker_out_drains_it() {
        let p = plan(parts(&[&[1, 2], &[2, 3], &[3, 1]]), &[1, 2], None, false).unwrap();
        assert_eq!(placed(&p), [[1, 2], [2, 1], [1, 2]]);
    }

    #[test]
    fn rebalancing_evens_replicas_and_leaders() {
        let p = plan(parts(&[&[1], &[1], &[1], &[1]]), &[1, 2], None, true).unwrap();
        assert_eq!(placed(&p), [[1], [1], [2], [2]]);
        let p = plan(parts(&[&[1, 2], &[1, 2], &[1, 2], &[1, 2]]), &[1, 2], None, true).unwrap();
        assert_eq!(p.iter().filter(|m| m.replicas[0] == 1).count(), 2);
    }
}
