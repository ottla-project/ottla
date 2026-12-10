//! One search over everything in a cluster that has a name.

use axum::Json;
use axum::extract::{Path, Query, State};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::msgindex::Hit;
use crate::rbac::{Action, Resource};

const MAX_PER_KIND: usize = 50;

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Params {
    #[serde(default)]
    q: String,
}

#[derive(Serialize, Default, schemars::JsonSchema)]
#[schemars(rename = "SearchHits")]
pub struct Hits {
    topics: Vec<String>,
    groups: Vec<String>,
    schemas: Vec<String>,
    /// Connect cluster, connector.
    connectors: Vec<(String, String)>,
}

/// Lower is better: exact, prefix, word start, anywhere. `None` is no match. Every term must match.
fn rank(name: &str, terms: &[String]) -> Option<usize> {
    let name = name.to_lowercase();
    terms.iter().try_fold(0, |worst, t| {
        let at = name.find(t.as_str())?;
        let score = match at {
            0 if name.len() == t.len() => 0,
            0 => 1,
            _ if !name.as_bytes()[at - 1].is_ascii_alphanumeric() => 2,
            _ => 3,
        };
        Some(worst.max(score))
    })
}

/// The best matches first, then by name.
fn pick<T>(items: impl IntoIterator<Item = T>, name: impl Fn(&T) -> &str, terms: &[String]) -> Vec<T> {
    let mut hits: Vec<(usize, T)> = items.into_iter().filter_map(|i| Some((rank(name(&i), terms)?, i))).collect();
    hits.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| name(&a.1).cmp(name(&b.1))));
    hits.into_iter().take(MAX_PER_KIND).map(|(_, i)| i).collect()
}

/// A part that is down or not configured contributes nothing rather than failing the search.
pub async fn run(State(s): S, a: Access, Path(c): Path<String>, Query(q): Query<Params>) -> R<Hits> {
    a.cluster(&c)?;
    let terms: Vec<String> = q.q.split_whitespace().map(str::to_lowercase).collect();
    if terms.is_empty() {
        return Ok(Json(Hits::default()));
    }
    let b = s.backend(&c).await?;
    let subjects = async {
        match s.registry(&c) {
            Ok(r) => r.client.subjects(None).await.unwrap_or_default(),
            Err(_) => vec![],
        }
    };
    let connectors = async {
        let mut out = vec![];
        for (connect, client) in s.connects(&c).unwrap_or_default() {
            if let (true, Ok(Value::Object(map))) = (a.allowed(&c, Resource::Connect, Action::View, connect), client.connectors().await) {
                out.extend(map.into_iter().map(|(name, _)| (connect.clone(), name)));
            }
        }
        out
    };
    let (topics, groups, subjects, connectors) = tokio::join!(b.topic_names(), b.groups(), subjects, connectors);
    let seen = |r: Resource, n: &str| a.allowed(&c, r, Action::View, n);
    Ok(Json(Hits {
        topics: pick(topics.unwrap_or_default().into_iter().filter(|t| seen(Resource::Topic, t)), |t| t, &terms),
        groups: pick(groups.unwrap_or_default().into_iter().map(|g| g.id).filter(|g| seen(Resource::Consumer, g)), |g| g, &terms),
        schemas: pick(subjects.into_iter().filter(|n| seen(Resource::Schema, n)), |n| n, &terms),
        connectors: pick(connectors.into_iter().filter(|(_, n)| seen(Resource::Connector, n)), |(_, n)| n, &terms),
    }))
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct MessageParams {
    /// Words that must all appear in the key or value, 3 characters or more each.
    q: String,
}

/// The newest records (up to 50) whose indexed text has every word, in the topics the caller may read.
pub async fn messages(State(s): S, a: Access, Path(c): Path<String>, Query(q): Query<MessageParams>) -> R<Vec<Hit>> {
    a.cluster(&c)?;
    let cfg = s.message_index.as_ref().filter(|i| crate::rbac::glob(&i.clusters, &c)).ok_or_else(|| ApiError::not_found(format!("message index of cluster {c}")))?;
    let topics = crate::msgindex::indexed(cfg.path.clone(), c.clone()).await.map_err(ApiError::bad_gateway)?;
    let topics = topics.into_iter().filter(|t| a.allowed(&c, Resource::Topic, Action::MessagesRead, t)).collect();
    Ok(Json(crate::msgindex::search(cfg.path.clone(), c, topics, &q.q).await.map_err(ApiError::bad_request)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranks_exact_prefix_word_then_anywhere_and_needs_every_term() {
        let t = |s: &str| vec![s.to_string()];
        assert_eq!(
            [rank("orders", &t("orders")), rank("orders-dlq", &t("orders")), rank("eu.orders", &t("orders")), rank("reorders", &t("orders")), rank("payments", &t("orders"))],
            [Some(0), Some(1), Some(2), Some(3), None]
        );
        let names = ["reorders", "eu.orders", "orders-dlq", "orders", "payments"].map(String::from);
        assert_eq!(pick(names.clone(), |n| n, &t("orders")), ["orders", "orders-dlq", "eu.orders", "reorders"]);
        assert_eq!(pick(names, |n| n, &["ord".to_string(), "dlq".to_string()]), ["orders-dlq"]);
    }
}
