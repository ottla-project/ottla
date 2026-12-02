use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use ottla_kafka::model::*;
use serde::{Deserialize, Serialize};

use crate::auth::{self, Access};
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::AppState;

type S = State<Arc<AppState>>;
type R<T> = Result<Json<T>, ApiError>;

/// Every handler below takes [`Access`], which rejects unauthenticated callers.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/auth/login", post(auth::login))
        .route("/auth/logout", post(auth::logout))
        .route("/auth/me", get(auth::me))
        .route("/clusters", get(clusters))
        .route("/clusters/{c}", get(overview))
        .route("/clusters/{c}/topics", get(topics))
        .route("/clusters/{c}/topics/{name}", get(topic))
        .route("/clusters/{c}/topics/{name}/messages", get(messages))
        .route("/clusters/{c}/groups", get(groups))
        .route("/clusters/{c}/groups/{id}", get(group))
        .fallback(|| async { ApiError::not_found("endpoint") })
}

#[derive(Serialize)]
struct ClusterRef {
    name: String,
    bootstrap: String,
}

async fn clusters(State(s): S, a: Access) -> Json<Vec<ClusterRef>> {
    let visible = s.configs().filter(|c| a.sees_cluster(&c.name));
    Json(visible.map(|c| ClusterRef { name: c.name.clone(), bootstrap: c.bootstrap.clone() }).collect())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Overview {
    #[serde(flatten)]
    cluster: Cluster,
    topics: usize,
    groups: usize,
}

async fn overview(State(s): S, a: Access, Path(c): Path<String>) -> R<Overview> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let (cluster, topics, groups) = tokio::try_join!(b.cluster(), b.topic_names(), b.groups())?;
    let topics = topics.iter().filter(|t| a.allowed(&c, Resource::Topic, Action::View, t)).count();
    let groups = groups.iter().filter(|g| a.allowed(&c, Resource::Consumer, Action::View, &g.id)).count();
    Ok(Json(Overview { cluster, topics, groups }))
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    page: usize,
    size: Option<usize>,
    #[serde(default)]
    internal: bool,
}

#[derive(Serialize)]
struct Page<T> {
    total: usize,
    items: Vec<T>,
}

/// Filters and pages on names first, then describes only the requested page.
async fn topics(State(s): S, a: Access, Path(c): Path<String>, Query(q): Query<ListQuery>) -> R<Page<TopicSummary>> {
    a.cluster(&c)?;
    let b = s.backend(&c).await?;
    let needle = q.q.to_lowercase();
    let mut names = b.topic_names().await?;
    names.retain(|n| {
        (q.internal || !n.starts_with("__")) && n.to_lowercase().contains(&needle) && a.allowed(&c, Resource::Topic, Action::View, n)
    });
    names.sort();
    let total = names.len();
    let size = q.size.unwrap_or(50).clamp(1, 500);
    let page: Vec<String> = names.into_iter().skip(q.page.saturating_mul(size)).take(size).collect();
    let items = b.topics(&page).await?.iter().map(Topic::summary).collect();
    Ok(Json(Page { total, items }))
}

async fn topic(State(s): S, a: Access, Path((c, name)): Path<(String, String)>) -> R<Topic> {
    a.check(&c, Resource::Topic, Action::View, &name)?;
    let b = s.backend(&c).await?;
    let t = b.topics(std::slice::from_ref(&name)).await?.pop();
    Ok(Json(t.ok_or_else(|| ApiError::not_found(format!("topic {name}")))?))
}

#[derive(Deserialize)]
struct MessagesQuery {
    partition: Option<i32>,
    limit: Option<usize>,
}

async fn messages(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Query(q): Query<MessagesQuery>) -> R<Vec<Message>> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    let b = s.backend(&c).await?;
    Ok(Json(b.latest_messages(&name, q.partition, q.limit.unwrap_or(50).clamp(1, 500)).await?))
}

async fn group(State(s): S, a: Access, Path((c, id)): Path<(String, String)>) -> R<GroupDetail> {
    a.check(&c, Resource::Consumer, Action::View, &id)?;
    let mut g = s.backend(&c).await?.group(&id).await?;
    // Offsets name topics; show only the ones this caller may see.
    g.offsets.retain(|o| a.allowed(&c, Resource::Topic, Action::View, &o.topic));
    Ok(Json(g))
}

async fn groups(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<Group>> {
    a.cluster(&c)?;
    let mut groups = s.backend(&c).await?.groups().await?;
    groups.retain(|g| a.allowed(&c, Resource::Consumer, Action::View, &g.id));
    Ok(Json(groups))
}
