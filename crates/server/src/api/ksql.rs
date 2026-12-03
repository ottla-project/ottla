use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{R, S};
use crate::auth::Access;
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

/// `{query: {columns, rows, cut}}` for SELECT and PRINT, `{statements: [...]}` (ksqlDB's own reply) for the rest.
pub async fn run(State(s): S, a: Access, Path(c): Path<String>, Json(b): Json<Body>) -> R<Value> {
    a.check(&c, Resource::Ksql, Action::Execute, "")?;
    let client = s.ksql(&c)?;
    Ok(Json(if is_query(&b.ksql) {
        json!({ "query": client.query(&b.ksql, MAX_ROWS, DEADLINE).await? })
    } else {
        json!({ "statements": client.statement(&b.ksql).await? })
    }))
}

pub async fn info(State(s): S, a: Access, Path(c): Path<String>) -> R<Value> {
    a.check(&c, Resource::Ksql, Action::View, "")?;
    Ok(Json(s.ksql(&c)?.info().await?))
}
