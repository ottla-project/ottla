//! Download of a bounded message read as CSV.

use std::convert::Infallible;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use ottla_kafka::model::{Message, MessageEvent, Mode};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use super::{MESSAGE_BUFFER, MessagesQuery, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::filter::Filter;
use crate::rbac::{Action, Resource};

/// Most records one export writes.
const MAX_ROWS: usize = 1_000_000;

/// A spreadsheet runs a cell that starts like a formula, and the text comes from whoever produced the record:
/// such a cell gets a leading quote, as the browser's own export gives it.
fn field(s: &str) -> String {
    let s = if s.starts_with(['=', '+', '-', '@', '\t', '\r']) { &format!("'{s}") } else { s };
    if s.contains(['"', ',', '\n', '\r']) { format!("\"{}\"", s.replace('"', "\"\"")) } else { s.to_string() }
}

fn row(m: &Message) -> String {
    let headers = if m.headers.is_empty() { String::new() } else { serde_json::to_string(&m.headers).unwrap_or_default() };
    let opt = |s: &Option<String>| s.as_deref().map(field).unwrap_or_default();
    format!("{},{},{},{},{},{}\n", m.partition, m.offset, m.timestamp, opt(&m.key), opt(&m.value), field(&headers))
}

/// Same query as the message stream, untruncated; `limit` defaults to everything up to [`MAX_ROWS`].
pub async fn csv(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Query(mut q): Query<MessagesQuery>) -> Result<Response, ApiError> {
    a.check(&c, Resource::Topic, Action::MessagesRead, &name)?;
    if q.mode == Mode::Tailing {
        return Err(ApiError::bad_request("a live tail has no end to export"));
    }
    let masks = s.masks(&c, &name);
    let filter = q.filter.take().filter(|f| !f.trim().is_empty()).map(|f| Filter::compile(&f, masks.clone())).transpose().map_err(ApiError::bad_request)?;
    q.limit.get_or_insert(MAX_ROWS);
    let registry = super::registry_for(&s, &a, &c, &name, q.key_serde, q.value_serde)?;
    let mut query = q.parse(masks, MAX_ROWS, registry.as_ref())?;
    query.full = true;
    query.filter = filter.map(|f| f.with_decoders(query.decode.clone()).into_record_filter());
    let b = s.backend(&c).await?;
    let (tx, rx) = tokio::sync::mpsc::channel(MESSAGE_BUFFER);
    let topic = name.clone();
    tokio::spawn(async move {
        if let Err(e) = b.messages(&topic, query, tx.clone()).await {
            let _ = tx.send(MessageEvent::Error(e.to_string())).await;
        }
    });
    let head = tokio_stream::once("partition,offset,timestamp,key,value,headers\n".to_string());
    let rows = ReceiverStream::new(rx).filter_map(|e| match e {
        MessageEvent::Message(m) => Some(row(&m)),
        // The status line is long gone; a broken read ends the file with a marker row.
        MessageEvent::Error(e) => Some(format!("#error,{}\n", field(&e))),
        MessageEvent::Done(d) if d.partial => Some("#error,some partitions did not answer; the export is incomplete\n".into()),
        _ => None,
    });
    let body = Body::from_stream(head.chain(rows).map(Ok::<_, Infallible>));
    let file = name.replace(|ch: char| !(ch.is_ascii_alphanumeric() || "._-".contains(ch)), "_");
    Ok(([(CONTENT_TYPE, "text/csv; charset=utf-8".to_string()), (CONTENT_DISPOSITION, format!("attachment; filename=\"{file}.csv\""))], body).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_only_what_needs_it() {
        assert_eq!(field("plain"), "plain");
        assert_eq!(field("a,b"), "\"a,b\"");
        assert_eq!(field("say \"hi\"\n"), "\"say \"\"hi\"\"\n\"");
        assert_eq!((field("=1+1"), field("@SUM(A1)"), field("-5"), field("=a,b")), ("'=1+1".into(), "'@SUM(A1)".into(), "'-5".into(), "\"'=a,b\"".into()));
    }
}
