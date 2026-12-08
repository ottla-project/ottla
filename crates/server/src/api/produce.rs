use axum::Json;
use axum::extract::{Path, State};
use ottla_kafka::model::{Header, ProduceRecord, Produced};
use ottla_serde::Serde as Format;
use serde::Deserialize;

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "ProduceBody")]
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
    /// Character encoding the string serde writes; UTF-8 when absent.
    encoding: Option<String>,
    /// Ignored between the bytes of hex input.
    hex_sep: Option<String>,
}

pub async fn produce(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Json(b): Json<Body>) -> R<Produced> {
    a.check(&c, Resource::Topic, Action::MessagesProduce, &name)?;
    let opts = ottla_serde::Options::new(b.encoding.as_deref(), false, b.hex_sep.as_deref()).map_err(ApiError::bad_request)?;
    // Schema Registry writes with the latest schema of the subject TopicNameStrategy gives: <topic>-key, <topic>-value.
    let encode = async |f: Format, text: Option<String>, what: &str| -> Result<Option<Vec<u8>>, ApiError> {
        let Some(t) = text else { return Ok(None) };
        let bytes = match f {
            Format::SchemaRegistry => s.registry(&c)?.encode(&format!("{name}-{what}"), &t).await,
            Format::ProtobufFile => ottla_serde::protofile::encode(&s.proto(&c, &name, what == "key")?, &t),
            Format::Wasm => {
                let plugin = s.wasm(&c, &name)?;
                ottla_kafka::heavy(|| plugin.encode(&t, what == "key")).await
            }
            _ => f.encode_with(&t, &opts),
        };
        bytes.map(Some).map_err(|e| ApiError::bad_request(format!("{what}: {e}")))
    };
    let record = ProduceRecord {
        partition: b.partition,
        key: encode(b.key_serde, b.key, "key").await?,
        value: encode(b.value_serde, b.value, "value").await?,
        headers: b.headers.into_iter().map(|h| (h.key, h.value.map(String::into_bytes))).collect(),
        timestamp: b.timestamp,
    };
    Ok(Json(s.backend(&c).await?.produce(&name, record).await?))
}
