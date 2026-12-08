//! Endpoints that change the cluster, and the reads only its admin screens use.

use std::collections::{BTreeMap, HashMap};

use axum::Json;
use axum::extract::{Path, Query, State};
use ottla_kafka::admin::*;
use ottla_kafka::model::Topic;
use serde::{Deserialize, Serialize};

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

type Done = Result<(), ApiError>;

pub async fn create_topic(State(s): S, a: Access, Path(c): Path<String>, Json(t): Json<NewTopic>) -> Done {
    a.check(&c, Resource::Topic, Action::Create, &t.name)?;
    Ok(s.backend(&c).await?.create_topic(t).await?)
}

pub async fn delete_topic(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> Done {
    a.check(&c, Resource::Topic, Action::Delete, &name)?;
    Ok(s.backend(&c).await?.delete_topic(&name).await?)
}

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "PartitionCount")]
pub struct Partitions {
    total: i32,
}

pub async fn add_partitions(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(p): Json<Partitions>) -> Done {
    a.check(&c, Resource::Topic, Action::Edit, &name)?;
    Ok(s.backend(&c).await?.add_partitions(&name, p.total).await?)
}

#[derive(Deserialize, Default, schemars::JsonSchema)]
pub struct Purge {
    /// Partition to the first offset kept; every partition, emptied, when absent.
    before: Option<BTreeMap<i32, i64>>,
}

pub async fn delete_records(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, body: Option<Json<Purge>>) -> Done {
    a.check(&c, Resource::Topic, Action::MessagesDelete, &name)?;
    let b = s.backend(&c).await?;
    let before = match body.and_then(|Json(p)| p.before) {
        Some(before) => before,
        None => {
            let t: Topic = b.topics(std::slice::from_ref(&name)).await?.pop().ok_or_else(|| ApiError::not_found(format!("topic {name}")))?;
            t.partitions.iter().map(|p| (p.id, -1)).collect()
        }
    };
    Ok(b.delete_records(&name, before).await?)
}

pub async fn topic_config(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Vec<ConfigEntry>> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    Ok(Json(s.backend(&c).await?.configs(&ConfigTarget::Topic(name)).await?))
}

type Changes = BTreeMap<String, Option<String>>;

pub async fn alter_topic_config(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(changes): Json<Changes>) -> Done {
    a.check(&c, Resource::Topic, Action::Edit, &name)?;
    Ok(s.backend(&c).await?.alter_configs(&ConfigTarget::Topic(name), changes).await?)
}

pub async fn broker_config(State(s): S, a: Access, Path((c, id)): Path<(String, i32)>) -> R<Vec<ConfigEntry>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.configs(&ConfigTarget::Broker(id)).await?))
}

pub async fn alter_broker_config(State(s): S, a: Access, Path((c, id)): Path<(String, i32)>, Json(changes): Json<Changes>) -> Done {
    a.check(&c, Resource::ClusterConfig, Action::Edit, "")?;
    Ok(s.backend(&c).await?.alter_configs(&ConfigTarget::Broker(id), changes).await?)
}

pub async fn log_dirs(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<LogDir>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    let mut dirs = s.backend(&c).await?.log_dirs().await?;
    for d in &mut dirs {
        d.replicas.retain(|r| a.allowed(&c, Resource::Topic, Action::View, &r.topic));
    }
    Ok(Json(dirs))
}

pub async fn reassignments(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Reassignment>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    let mut moving = s.backend(&c).await?.reassignments().await?;
    moving.retain(|r| a.allowed(&c, Resource::Topic, Action::View, &r.topic));
    Ok(Json(moving))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Reassign {
    topic: String,
    partition: i32,
    /// Null cancels the reassignment in progress.
    replicas: Option<Vec<i32>>,
}

pub async fn reassign(State(s): S, a: Access, Path(c): Path<String>, Json(r): Json<Reassign>) -> Done {
    a.check(&c, Resource::Topic, Action::Edit, &r.topic)?;
    Ok(s.backend(&c).await?.reassign(&r.topic, r.partition, r.replicas).await?)
}

pub async fn elect_leader(State(s): S, a: Access, Path((c, name, partition)): Path<(String, String, i32)>) -> Done {
    a.check(&c, Resource::Topic, Action::Edit, &name)?;
    Ok(s.backend(&c).await?.elect_preferred_leader(&name, partition).await?)
}

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "OffsetReset")]
pub struct Reset {
    topic: String,
    #[serde(default)]
    partitions: Vec<i32>,
    #[serde(flatten)]
    to: ResetTo,
    /// Only answer where each partition would land.
    #[serde(default, rename = "dryRun")]
    dry_run: bool,
}

/// Returns the new offset of each partition.
pub async fn reset_offsets(State(s): S, a: Access, Path((c, id)): Path<(String, String)>, Json(r): Json<Reset>) -> R<BTreeMap<i32, i64>> {
    a.check(&c, Resource::Consumer, if r.dry_run { Action::View } else { Action::ResetOffsets }, &id)?;
    // The answer is the topic's offsets.
    a.check(&c, Resource::Topic, Action::View, &r.topic)?;
    Ok(Json(s.backend(&c).await?.reset_offsets(&id, &r.topic, &r.partitions, r.to, r.dry_run).await?))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct OfTopic {
    topic: String,
}

pub async fn delete_group_offsets(State(s): S, a: Access, Path((c, id)): Path<(String, String)>, Query(q): Query<OfTopic>) -> Done {
    a.check(&c, Resource::Consumer, Action::ResetOffsets, &id)?;
    a.check(&c, Resource::Topic, Action::View, &q.topic)?;
    Ok(s.backend(&c).await?.delete_group_offsets(&id, &q.topic).await?)
}

/// Names of the client-metrics subscriptions (KIP-714): what brokers ask clients to send them.
pub async fn client_metrics(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<String>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.client_metrics().await?))
}

pub async fn client_metrics_config(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Vec<ConfigEntry>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.configs(&ConfigTarget::ClientMetrics(name)).await?))
}

/// Setting a value on a name that has none creates the subscription; resetting every value removes it.
pub async fn alter_client_metrics(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(changes): Json<Changes>) -> Done {
    a.check(&c, Resource::ClusterConfig, Action::Edit, "")?;
    Ok(s.backend(&c).await?.alter_configs(&ConfigTarget::ClientMetrics(name), changes).await?)
}

pub async fn group_config(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> R<Vec<ConfigEntry>> {
    a.check(&c, Resource::Consumer, Action::View, &id)?;
    Ok(Json(s.backend(&c).await?.configs(&ConfigTarget::Group(id)).await?))
}

pub async fn alter_group_config(State(s): S, a: Access, Path((c, id)): Path<(String, String)>, Json(changes): Json<Changes>) -> Done {
    a.check(&c, Resource::Consumer, Action::Edit, &id)?;
    Ok(s.backend(&c).await?.alter_configs(&ConfigTarget::Group(id), changes).await?)
}

pub async fn delete_group(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> Done {
    a.check(&c, Resource::Consumer, Action::Delete, &id)?;
    Ok(s.backend(&c).await?.delete_group(&id).await?)
}

/// Lag by group id, for the groups and topics the caller may see.
pub async fn group_lags(State(s): S, a: Access, Path(c): Path<String>) -> R<HashMap<String, GroupLag>> {
    a.cluster(&c)?;
    let mut lags = s.backend(&c).await?.group_lags().await?;
    lags.retain(|id, _| a.allowed(&c, Resource::Consumer, Action::View, id));
    for l in lags.values_mut() {
        l.topics.retain(|t, _| a.allowed(&c, Resource::Topic, Action::View, t));
    }
    Ok(Json(lags))
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct TopicGroup {
    id: String,
    state: Option<String>,
    /// This topic's share of the group's lag.
    lag: i64,
}

/// The groups holding offsets for the topic.
pub async fn topic_groups(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Vec<TopicGroup>> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    let b = s.backend(&c).await?;
    let (groups, lags) = tokio::try_join!(b.groups(), b.group_lags())?;
    let rows = groups.into_iter().filter(|g| a.allowed(&c, Resource::Consumer, Action::View, &g.id));
    Ok(Json(rows.filter_map(|g| Some(TopicGroup { lag: *lags.get(&g.id)?.topics.get(&name)?, id: g.id, state: g.state })).collect()))
}

pub async fn acls(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Acl>> {
    a.check(&c, Resource::Acl, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.acls().await?))
}

pub async fn create_acl(State(s): S, a: Access, Path(c): Path<String>, Json(acl): Json<Acl>) -> Done {
    a.check(&c, Resource::Acl, Action::Edit, "")?;
    Ok(s.backend(&c).await?.create_acl(acl).await?)
}

pub async fn delete_acl(State(s): S, a: Access, Path(c): Path<String>, Json(acl): Json<Acl>) -> Done {
    a.check(&c, Resource::Acl, Action::Edit, "")?;
    match s.backend(&c).await?.delete_acl(acl).await? {
        0 => Err(ApiError::not_found("ACL")),
        _ => Ok(()),
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AclSync {
    acls: Vec<Acl>,
    /// Also delete the bindings the list does not have.
    #[serde(default)]
    delete: bool,
    /// Only answer what would change.
    #[serde(default)]
    dry_run: bool,
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct AclPlan {
    create: Vec<Acl>,
    delete: Vec<Acl>,
    applied: bool,
}

/// What to create and delete so the cluster has the wanted bindings.
fn acl_plan(current: &[Acl], wanted: &[Acl], delete: bool) -> (Vec<Acl>, Vec<Acl>) {
    let mut create: Vec<Acl> = vec![];
    for w in wanted {
        if !current.contains(w) && !create.contains(w) {
            create.push(w.clone());
        }
    }
    (create, if delete { current.iter().filter(|c| !wanted.contains(c)).cloned().collect() } else { vec![] })
}

/// Creates the listed bindings that are missing; with `delete`, makes the cluster's bindings exactly the list.
pub async fn sync_acls(State(s): S, a: Access, Path(c): Path<String>, Json(r): Json<AclSync>) -> R<AclPlan> {
    a.check(&c, Resource::Acl, if r.dry_run { Action::View } else { Action::Edit }, "")?;
    if r.acls.is_empty() {
        return Err(ApiError::bad_request("the list is empty"));
    }
    let b = s.backend(&c).await?;
    let (create, delete) = acl_plan(&b.acls().await?, &r.acls, r.delete);
    if !r.dry_run {
        // Grants first, so a principal moved between bindings is never without both.
        for acl in &create {
            b.create_acl(acl.clone()).await?;
        }
        for acl in &delete {
            b.delete_acl(acl.clone()).await?;
        }
    }
    Ok(Json(AclPlan { create, delete, applied: !r.dry_run }))
}

pub async fn scram_users(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<ScramUser>> {
    a.check(&c, Resource::Acl, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.scram_users().await?))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ScramUpsert {
    mechanism: String,
    password: String,
    iterations: Option<i32>,
}

pub async fn upsert_scram(State(s): S, a: Access, Path((c, user)): Path<(String, String)>, Json(u): Json<ScramUpsert>) -> Done {
    a.check(&c, Resource::Acl, Action::Edit, "")?;
    Ok(s.backend(&c).await?.upsert_scram(&user, &u.mechanism, &u.password, u.iterations.unwrap_or(4096)).await?)
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Mechanism {
    mechanism: String,
}

pub async fn delete_scram(State(s): S, a: Access, Path((c, user)): Path<(String, String)>, Query(q): Query<Mechanism>) -> Done {
    a.check(&c, Resource::Acl, Action::Edit, "")?;
    Ok(s.backend(&c).await?.delete_scram(&user, &q.mechanism).await?)
}

pub async fn quotas(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Quota>> {
    a.check(&c, Resource::ClientQuota, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.quotas().await?))
}

/// Coordinator state rather than any one topic's, so it goes with the cluster's configuration.
pub async fn transactions(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Transaction>> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    Ok(Json(s.backend(&c).await?.transactions().await?))
}

pub async fn transaction(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> R<TransactionDetail> {
    a.check(&c, Resource::ClusterConfig, Action::View, "")?;
    let mut t = s.backend(&c).await?.transaction(&id).await?;
    t.partitions.retain(|p| a.allowed(&c, Resource::Topic, Action::View, &p.topic));
    Ok(Json(t))
}

pub async fn alter_quota(State(s): S, a: Access, Path(c): Path<String>, Json(q): Json<QuotaChange>) -> Done {
    a.check(&c, Resource::ClientQuota, Action::Edit, "")?;
    Ok(s.backend(&c).await?.alter_quota(q).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_plan_creates_the_missing_and_deletes_the_rest_only_when_asked() {
        let acl = |principal: &str, operation: &str| Acl {
            resource_type: "TOPIC".into(),
            resource_name: "orders".into(),
            pattern_type: "LITERAL".into(),
            principal: principal.into(),
            host: "*".into(),
            operation: operation.into(),
            permission: "ALLOW".into(),
        };
        let current = [acl("User:a", "READ"), acl("User:b", "WRITE")];
        let wanted = [acl("User:a", "READ"), acl("User:c", "READ"), acl("User:c", "READ")];
        assert_eq!(acl_plan(&current, &wanted, false), (vec![acl("User:c", "READ")], vec![]));
        assert_eq!(acl_plan(&current, &wanted, true), (vec![acl("User:c", "READ")], vec![acl("User:b", "WRITE")]));
    }
}
