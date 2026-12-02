use axum::Json;
use axum::extract::{Path, State};
use ottla_kafka::model::{Header, ProduceRecord, Produced};
use ottla_serde::Serde as Format;
use serde::Deserialize;

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Body {
    partition: Option<i32>,
    /// Text in `keySerde`; null or absent for no key.
    key: Option<String>,
    /// Null or absent writes a tombstone.
    value: Option<String>,
    /// Header values are written as UTF-8.
    #[serde(default)]
    headers: Vec<Header>,
    timestamp: Option<i64>,
    #[serde(default)]
    key_serde: Format,
    #[serde(default)]
    value_serde: Format,
}

pub async fn produce(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(b): Json<Body>) -> R<Produced> {
    a.check(&c, Resource::Topic, Action::MessagesProduce, &name)?;
    let encode = |f: Format, text: Option<String>, what: &str| {
        text.map(|t| f.encode(&t).map_err(|e| ApiError::bad_request(format!("{what}: {e}")))).transpose()
    };
    let record = ProduceRecord {
        partition: b.partition,
        key: encode(b.key_serde, b.key, "key")?,
        value: encode(b.value_serde, b.value, "value")?,
        headers: b.headers.into_iter().map(|h| (h.key, h.value.map(String::into_bytes))).collect(),
        timestamp: b.timestamp,
    };
    Ok(Json(s.backend(&c).await?.produce(&name, record).await?))
}
