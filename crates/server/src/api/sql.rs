//! SQL over a topic: a bounded read is loaded into an in-memory SQLite table and queried there.

use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, Query, State};
use ottla_kafka::model::Message;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::ValueRef;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{MessagesQuery, R, S, collect_messages};
use crate::auth::Access;
use crate::error::ApiError;

/// The most records one query loads.
const MAX_RECORDS: usize = 100_000;
/// The most rows an answer carries.
const MAX_ROWS: usize = 1000;
const DEADLINE: Duration = Duration::from_secs(10);
const DENIED: &str = "only a SELECT over messages is run here";
/// SQLite looks at the deadline where a query loops, not inside an expression, so what one expression can
/// cost is bounded instead: by the length of the statement, of a text it reads or builds, and of a LIKE or
/// GLOB pattern, with [`linear`] in place of the functions whose time was the product of two lengths.
const MAX_SQL: usize = 4 << 10;
const MAX_CELL: i32 = 256 << 10;
const MAX_PATTERN: i32 = 64;
/// The deadline is looked at every this many steps of the query.
const CHECKED: i32 = 100;
/// What SQLite may allocate, for every query running at once.
const MAX_HEAP: usize = 512 << 20;
/// How long the records of a query may take to read.
const COLLECT: std::time::Duration = std::time::Duration::from_secs(30);
/// Queries running at once; the others wait.
static RUNNING: std::sync::LazyLock<std::sync::Arc<tokio::sync::Semaphore>> = std::sync::LazyLock::new(|| std::sync::Arc::new(tokio::sync::Semaphore::new(2)));

/// The most an answer weighs, in bytes of its values; rows past it are cut like rows past [`MAX_ROWS`].
const MAX_ANSWER: usize = 16 << 20;

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "SqlBody")]
pub struct Body {
    /// One SELECT over `messages(partition, offset, timestamp, key, value, headers)`. Key and value are text,
    /// so JSON is reached with `value ->> '$.field'`; `headers` is a JSON object.
    sql: String,
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "SqlResult")]
pub struct Reply {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    /// More rows matched than are returned.
    cut: bool,
    /// Records loaded into the table.
    loaded: usize,
    /// The topic had more records in the range than were loaded.
    more: bool,
}

/// Column names, rows, and whether more rows matched.
type Table = (Vec<String>, Vec<Vec<Value>>, bool);

/// instr, replace and two-argument trim as SQLite has them for text, in time linear in their arguments.
fn linear(db: &rusqlite::Connection) -> rusqlite::Result<()> {
    use rusqlite::functions::{Context, FunctionFlags};
    fn text(c: &Context<'_>, i: usize) -> Option<String> {
        match c.get_raw(i) {
            ValueRef::Null => None,
            ValueRef::Integer(n) => Some(n.to_string()),
            ValueRef::Real(f) => Some(f.to_string()),
            ValueRef::Text(t) | ValueRef::Blob(t) => Some(String::from_utf8_lossy(t).into_owned()),
        }
    }
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    db.create_scalar_function("instr", 2, flags, |c| {
        let (Some(x), Some(y)) = (text(c, 0), text(c, 1)) else { return Ok(None) };
        Ok(Some(x.find(&y).map_or(0, |at| x[..at].chars().count() as i64 + 1)))
    })?;
    db.create_scalar_function("replace", 3, flags, |c| {
        let (Some(x), Some(y), Some(z)) = (text(c, 0), text(c, 1), text(c, 2)) else { return Ok(None) };
        if y.is_empty() {
            return Ok(Some(x));
        }
        // Sized before it is built: each match may grow the text.
        let size = x.len() + x.matches(&y).count() * z.len().saturating_sub(y.len());
        if size > MAX_CELL as usize {
            return Err(rusqlite::Error::UserFunctionError("string or blob too big".into()));
        }
        Ok(Some(x.replace(&y, &z)))
    })?;
    for (name, start, end) in [("trim", true, true), ("ltrim", true, false), ("rtrim", false, true)] {
        db.create_scalar_function(name, 2, flags, move |c| {
            let (Some(x), Some(y)) = (text(c, 0), text(c, 1)) else { return Ok(None) };
            let set: std::collections::HashSet<char> = y.chars().collect();
            let mut out = x.as_str();
            if start {
                out = out.trim_start_matches(|ch| set.contains(&ch));
            }
            if end {
                out = out.trim_end_matches(|ch| set.contains(&ch));
            }
            Ok(Some(out.to_string()))
        })?;
    }
    Ok(())
}

fn query(messages: &[Message], sql: &str) -> Result<Table, String> {
    if sql.len() > MAX_SQL {
        return Err(format!("the statement is over {} KiB", MAX_SQL >> 10));
    }
    let e = |e: rusqlite::Error| e.to_string();
    let mut db = rusqlite::Connection::open_in_memory().map_err(e)?;
    // Sorting and grouping would otherwise spill to files with no bound; the heap limit is the process's, hence [`RUNNING`].
    db.execute_batch(&format!("PRAGMA temp_store = MEMORY; PRAGMA hard_heap_limit = {MAX_HEAP}")).map_err(e)?;
    db.execute_batch("CREATE TABLE messages (partition INTEGER, offset INTEGER, timestamp INTEGER, key TEXT, value TEXT, headers TEXT)").map_err(e)?;
    {
        let mut insert = db.prepare("INSERT INTO messages VALUES (?1, ?2, ?3, ?4, ?5, ?6)").map_err(e)?;
        for m in messages {
            let headers: serde_json::Map<String, Value> = m.headers.iter().map(|h| (h.key.clone(), h.value.clone().into())).collect();
            insert.execute(rusqlite::params![m.partition, m.offset, m.timestamp, m.key, m.value, Value::Object(headers).to_string()]).map_err(e)?;
        }
    }
    // The statement comes from the user: it may read the table and call functions, nothing else. ATTACH and
    // PRAGMA count as read-only to SQLite, so the authorizer is what keeps it off the file system.
    linear(&db).map_err(e)?;
    db.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, MAX_CELL).map_err(e)?;
    db.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, MAX_PATTERN).map_err(e)?;
    db.authorizer(Some(|c: AuthContext<'_>| match c.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => Authorization::Allow,
        AuthAction::Function { function_name } if function_name != "load_extension" => Authorization::Allow,
        _ => Authorization::Deny,
    }))
    .map_err(e)?;
    let started = Instant::now();
    db.progress_handler(CHECKED, Some(move || started.elapsed() > DEADLINE)).map_err(e)?;
    let mut stmt = db.prepare(sql).map_err(|x| if x.to_string().contains("not authorized") { DENIED.to_string() } else { e(x) })?;
    if !stmt.readonly() {
        return Err(DENIED.into());
    }
    let columns: Vec<String> = stmt.column_names().map(String::from).collect();
    let e = |x: rusqlite::Error| if x.to_string().contains("too big") { format!("a text of more than {} KiB is read or built", MAX_CELL >> 10) } else { e(x) };
    let mut found = stmt.query([]).map_err(e)?;
    let (mut rows, mut cut, mut weight) = (vec![], false, 0);
    while let Some(row) = found.next().map_err(e)? {
        let size = |i| match row.get_ref(i) {
            Ok(ValueRef::Text(t)) => t.len(),
            _ => 8,
        };
        weight += (0..columns.len()).map(size).sum::<usize>();
        if rows.len() == MAX_ROWS || weight > MAX_ANSWER {
            cut = true;
            break;
        }
        let cell = |i| match row.get_ref(i) {
            Ok(ValueRef::Integer(n)) => n.into(),
            Ok(ValueRef::Real(f)) => f.into(),
            Ok(ValueRef::Text(t)) => String::from_utf8_lossy(t).into_owned().into(),
            Ok(ValueRef::Blob(b)) => format!("<{} bytes>", b.len()).into(),
            _ => Value::Null,
        };
        rows.push((0..columns.len()).map(cell).collect());
    }
    Ok((columns, rows, cut))
}

/// Reads the records the query string selects, as a message read would (newest first, 10 000 unless `limit` says
/// otherwise, at most 100 000), and runs one SELECT over them.
pub async fn run(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Query(mut q): Query<MessagesQuery>, Json(b): Json<Body>) -> R<Reply> {
    q.limit.get_or_insert(10_000);
    a.check(&c, crate::rbac::Resource::Topic, crate::rbac::Action::MessagesRead, &name)?;
    // Taken before the records are collected, so those waiting hold nothing; and it goes with the query,
    // which runs on after a caller that hangs up.
    let turn = RUNNING.clone().acquire_owned().await;
    // A turn is not held for as long as a scan can be made to take.
    let collected = tokio::time::timeout(COLLECT, collect_messages(&s, &a, &c, &name, q, MAX_RECORDS, true)).await;
    let (messages, done) = collected.map_err(|_| ApiError::bad_request(format!("the records took more than {COLLECT:?} to read; narrow the range or lower the limit")))??;
    let loaded = messages.len();
    let work = move || {
        let _turn = turn;
        query(&messages, &b.sql)
    };
    let (columns, rows, cut) = tokio::task::spawn_blocking(work).await.map_err(|e| ApiError::bad_request(e.to_string()))?.map_err(ApiError::bad_request)?;
    Ok(Json(Reply { columns, rows, cut, loaded, more: done.is_some_and(|d| d.more) }))
}

#[cfg(test)]
mod tests {
    use ottla_kafka::model::Header;
    use serde_json::json;

    use super::*;

    fn message(offset: i64, value: &str) -> Message {
        let headers = vec![Header { key: "source".into(), value: Some("web".into()) }];
        Message {
            partition: 0,
            offset,
            timestamp: 1000 + offset,
            key: Some(format!("k{offset}")),
            value: Some(value.into()),
            key_size: 2,
            value_size: value.len(),
            headers,
            truncated: false,
            fallback: false,
        }
    }

    #[test]
    fn selects_over_json_values_and_headers() {
        let messages = [message(0, r#"{"amount": 5, "user": "amy"}"#), message(1, r#"{"amount": 7, "user": "bob"}"#), message(2, "not json")];
        let sql = "SELECT value ->> '$.user' AS user, value ->> '$.amount' AS amount, headers ->> '$.source' AS source FROM messages WHERE json_valid(value) AND value ->> '$.amount' > 5";
        assert_eq!(query(&messages, sql).unwrap(), (vec!["user".to_string(), "amount".into(), "source".into()], vec![vec![json!("bob"), json!(7), json!("web")]], false));
        assert_eq!(query(&messages, "SELECT count(*), max(offset) FROM messages").unwrap().1, [[json!(3), json!(2)]]);
        // The functions of [`linear`] answer as SQLite's own do.
        let sql = "SELECT instr('héllo', 'l'), instr('abc', 'x'), instr('abc', ''), instr(NULL, 'a'), replace('a-b-c', '-', '+'), replace('abc', '', 'x'), replace(120, 2, 'x'), trim('xxhixyx', 'yx'), ltrim('xxhix', 'x'), rtrim('xxhix', 'x'), trim('  hi ')";
        assert_eq!(query(&messages, sql).unwrap().1, [[json!(3), json!(0), json!(1), Value::Null, json!("a+b+c"), json!("abc"), json!("1x0"), json!("hi"), json!("hix"), json!("xxhi"), json!("hi")]]);
    }

    #[test]
    fn runs_nothing_that_writes_and_reports_bad_sql() {
        let messages = [message(0, "{}")];
        assert_eq!(query(&messages, "DELETE FROM messages").unwrap_err(), DENIED);
        assert!(query(&messages, "SELEC 1").unwrap_err().contains("syntax error"));
        for sql in ["ATTACH DATABASE '/tmp/ottla-sql-test.db' AS x", "PRAGMA database_list", "SELECT load_extension('x')"] {
            assert_eq!(query(&messages, sql).unwrap_err(), DENIED, "{sql}");
        }
        assert!(query(&messages, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5) SELECT sum(x) FROM c").is_ok());
        // Few rows of huge values are cut by weight, and no single value passes the cell limit.
        let (_, rows, cut) = query(&messages, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100) SELECT printf('%.*c', 200000, 'x') FROM c").unwrap();
        assert!(cut && rows.len() == MAX_ANSWER / 200_000);
        assert!(query(&messages, "SELECT printf('%.*c', 300000, 'x')").unwrap_err().contains("256 KiB"));
        assert!(query(&messages, "SELECT replace(printf('%.*c', 1000, 'x'), 'x', printf('%.*c', 1000, 'y'))").unwrap_err().contains("256 KiB"));
        assert!(query(&messages, &format!("SELECT 1 -- {}", "x".repeat(MAX_SQL))).is_err() && query(&messages, &format!("SELECT 'a' LIKE '{}'", "%a".repeat(40))).is_err());
        // A sort of more than memory holds fails; it does not go to disk.
        assert!(
            query(&messages, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM (SELECT x, randomblob(200000) b FROM c ORDER BY b)").unwrap_err().contains("memory")
        );
    }
}
