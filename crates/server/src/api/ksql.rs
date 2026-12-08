use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

/// A query's result is cut at this many rows or this long, whichever comes first.
const MAX_ROWS: usize = 1000;
const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "KsqlBody")]
pub struct Body {
    ksql: String,
}

fn is_query(ksql: &str) -> bool {
    let head = ksql.trim_start().to_ascii_uppercase();
    head.starts_with("SELECT") || head.starts_with("PRINT")
}

#[derive(Serialize, Default, schemars::JsonSchema)]
#[schemars(rename = "KsqlResult")]
pub struct Reply {
    /// For SELECT and PRINT.
    #[serde(skip_serializing_if = "Option::is_none")]
    query: Option<ottla_integr::ksql::Rows>,
    /// For the rest: ksqlDB's own reply, one object per statement.
    #[serde(skip_serializing_if = "Option::is_none")]
    statements: Option<Vec<Map<String, Value>>>,
}

/// ksqlDB's `/info`, passed through; this only describes it.
#[derive(schemars::JsonSchema)]
#[schemars(rename = "KsqlInfo")]
#[allow(dead_code)]
pub struct Info {
    #[serde(rename = "KsqlServerInfo")]
    server: ServerInfo,
}

#[derive(schemars::JsonSchema)]
#[schemars(rename = "KsqlServerInfo")]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct ServerInfo {
    version: String,
    kafka_cluster_id: String,
    ksql_service_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_status: Option<String>,
}

/// Whether every statement only lists or describes, or stops what runs: nothing that reads a topic or
/// sets something up to. Anything not recognized, a comment included, counts as reading.
fn lists(ksql: &str) -> bool {
    const WORDS: [&str; 8] = ["SHOW", "LIST", "DESCRIBE", "EXPLAIN", "TERMINATE", "DROP", "PAUSE", "RESUME"];
    let first = |s: &str| s.split_whitespace().next().is_some_and(|w| WORDS.contains(&w.to_ascii_uppercase().as_str()));
    ksql.split(';').filter(|s| !s.trim().is_empty()).all(first)
}

pub async fn run(State(s): S, a: Access, Path(c): Path<String>, Json(b): Json<Body>) -> R<Reply> {
    a.check(&c, Resource::Ksql, Action::Execute, "")?;
    let client = s.ksql(&c)?;
    // ksqlDB answers with records as they are; where topics are masked that would get around the masks.
    // ksqlDB answers with records as they are, and a persistent query copies them to another topic: where
    // topics are masked that would get around the masks.
    if !lists(&b.ksql) && s.masked(&c) {
        return Err(ApiError::denied("only SHOW, DESCRIBE and the like run on a cluster with masking rules: ksqlDB would return or copy the records unmasked"));
    }
    // A query reads whatever topics its streams are over, which is not told from its text.
    if !lists(&b.ksql) && !a.all(&c, Resource::Topic, Action::MessagesRead) {
        return Err(ApiError::denied("a statement can read or copy any topic, so all but SHOW, DESCRIBE and the like are for those who may read the messages of every topic"));
    }
    Ok(Json(if is_query(&b.ksql) {
        Reply { query: Some(client.query(&b.ksql, MAX_ROWS, DEADLINE).await?), ..Default::default() }
    } else {
        let statements = match client.statement(&b.ksql).await? {
            Value::Array(l) => l.into_iter().filter_map(|v| serde_json::from_value(v).ok()).collect(),
            Value::Object(m) => vec![m],
            _ => vec![],
        };
        Reply { statements: Some(statements), ..Default::default() }
    }))
}

#[derive(Serialize, Default, schemars::JsonSchema)]
#[schemars(rename = "KsqlObjects")]
pub struct Objects {
    /// As ksqlDB lists them: `name`, `topic`, `keyFormat`, `valueFormat`, `isWindowed`.
    streams: Vec<Map<String, Value>>,
    tables: Vec<Map<String, Value>>,
    /// `id`, `queryString`, `sinks`, `queryType`, `state`.
    queries: Vec<Map<String, Value>>,
}

/// Streams, tables and running queries.
pub async fn objects(State(s): S, a: Access, Path(c): Path<String>) -> R<Objects> {
    a.check(&c, Resource::Ksql, Action::View, "")?;
    let reply = s.ksql(&c)?.statement("SHOW STREAMS; SHOW TABLES; SHOW QUERIES;").await?;
    let list = |key: &str| reply.as_array().into_iter().flatten().find_map(|r| serde_json::from_value(r.get(key)?.clone()).ok()).unwrap_or_default();
    Ok(Json(Objects { streams: list("streams"), tables: list("tables"), queries: list("queries") }))
}

pub async fn info(State(s): S, a: Access, Path(c): Path<String>) -> R<Value> {
    a.check(&c, Resource::Ksql, Action::View, "")?;
    Ok(Json(s.ksql(&c)?.info().await?))
}

#[cfg(test)]
mod tests {
    use super::lists;

    #[test]
    fn only_listing_statements_do_not_count_as_reading() {
        assert!(lists("SHOW STREAMS;") && lists("describe s extended; LIST TOPICS") && lists("TERMINATE q1;"));
        for reads in
            ["SELECT * FROM s EMIT CHANGES;", "CREATE STREAM o WITH (kafka_topic='mine') AS SELECT * FROM s;", "SHOW STREAMS; INSERT INTO o SELECT * FROM s;", "-- x\nSHOW STREAMS;", "PRINT 'secret';"]
        {
            assert!(!lists(reads), "{reads}");
        }
    }
}
