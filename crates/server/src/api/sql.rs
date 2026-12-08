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
/// The longest text a query may build, in bytes.
const MAX_CELL: i32 = 4 << 20;
/// SQLite looks at the deadline where a query loops, not inside an expression or a function, and some of
/// its functions take minutes over long texts. So a query runs in a process of its own, ended this long
/// after the deadline if it is still there.
const GRACE: Duration = Duration::from_secs(2);
/// The deadline is looked at every this many steps of the query.
const CHECKED: i32 = 100;
/// What SQLite may allocate for a query.
const MAX_HEAP: usize = 512 << 20;
/// How long the records of a query may take to read.
const COLLECT: std::time::Duration = std::time::Duration::from_secs(30);
/// Queries running at once; the others wait.
static RUNNING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

/// The most an answer weighs, in bytes of its values as JSON; rows past it are cut like rows past [`MAX_ROWS`].
const MAX_ANSWER: usize = 16 << 20;
const MAX_NAMES: usize = 64 << 10;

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

/// A record as the table holds it; the last is the headers, a JSON object.
type Row = (i32, i64, i64, Option<String>, Option<String>, String);

fn as_rows(messages: &[Message]) -> Vec<Row> {
    let headers = |m: &Message| Value::Object(m.headers.iter().map(|h| (h.key.clone(), h.value.clone().into())).collect()).to_string();
    messages.iter().map(|m| (m.partition, m.offset, m.timestamp, m.key.clone(), m.value.clone(), headers(m))).collect()
}

/// The process a query runs in: the statement and its rows on stdin, the answer on stdout.
pub fn worker() -> anyhow::Result<()> {
    let (sql, rows): (String, Vec<Row>) = serde_json::from_reader(std::io::stdin().lock())?;
    Ok(serde_json::to_writer(std::io::stdout().lock(), &query(&rows, &sql))?)
}

/// Runs [`worker`] and ends it with the caller, or when it outlives the deadline.
async fn isolated(sql: &str, rows: Vec<Row>) -> Result<Table, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let e = |e: std::io::Error| format!("the query could not be run: {e}");
    let input = serde_json::to_vec(&(sql, rows)).map_err(|e| e.to_string())?;
    let mut run = tokio::process::Command::new(std::env::current_exe().map_err(e)?);
    run.arg("sql-worker").env_clear().stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::null()).kill_on_drop(true);
    let mut child = run.spawn().map_err(e)?;
    let (mut stdin, mut stdout) = child.stdin.take().zip(child.stdout.take()).ok_or("the query could not be run")?;
    let answer = async {
        stdin.write_all(&input).await?;
        drop(stdin);
        // No more is read than an answer can be; a worker that writes on ends with this call.
        let mut out = vec![];
        (&mut stdout).take(2 * MAX_ANSWER as u64).read_to_end(&mut out).await?;
        Ok(out)
    };
    let out = tokio::time::timeout(DEADLINE + GRACE, answer).await.map_err(|_| format!("the query ran over {DEADLINE:?}"))?.map_err(e)?;
    serde_json::from_slice(&out).unwrap_or_else(|_| Err("the query ran out of memory or was stopped".into()))
}

fn query(messages: &[Row], sql: &str) -> Result<Table, String> {
    let e = |e: rusqlite::Error| e.to_string();
    let mut db = rusqlite::Connection::open_in_memory().map_err(e)?;
    // Sorting and grouping would otherwise spill to files with no bound; the heap limit is the process's, hence [`RUNNING`].
    db.execute_batch(&format!("PRAGMA temp_store = MEMORY; PRAGMA hard_heap_limit = {MAX_HEAP}")).map_err(e)?;
    db.execute_batch("CREATE TABLE messages (partition INTEGER, offset INTEGER, timestamp INTEGER, key TEXT, value TEXT, headers TEXT)").map_err(e)?;
    {
        let mut insert = db.prepare("INSERT INTO messages VALUES (?1, ?2, ?3, ?4, ?5, ?6)").map_err(e)?;
        for m in messages {
            insert.execute(rusqlite::params![m.0, m.1, m.2, m.3, m.4, m.5]).map_err(e)?;
        }
    }
    // The statement comes from the user: it may read the table and call functions, nothing else. ATTACH and
    // PRAGMA count as read-only to SQLite, so the authorizer is what keeps it off the file system.
    db.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, MAX_CELL).map_err(e)?;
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
    if columns.iter().map(String::len).sum::<usize>() > MAX_NAMES {
        return Err(format!("the column names are over {} KiB together", MAX_NAMES >> 10));
    }
    let mut found = stmt.query([]).map_err(e)?;
    let (mut rows, mut cut, mut weight) = (vec![], false, 0);
    while let Some(row) = found.next().map_err(e)? {
        let cell = |i| match row.get_ref(i) {
            Ok(ValueRef::Integer(n)) => n.into(),
            Ok(ValueRef::Real(f)) => f.into(),
            Ok(ValueRef::Text(t)) => String::from_utf8_lossy(t).into_owned().into(),
            Ok(ValueRef::Blob(b)) => format!("<{} bytes>", b.len()).into(),
            _ => Value::Null,
        };
        let row: Vec<Value> = (0..columns.len()).map(cell).collect();
        // As it is sent: a control character takes six bytes there.
        weight += row.iter().map(|v| v.to_string().len()).sum::<usize>();
        if rows.len() == MAX_ROWS || weight > MAX_ANSWER {
            cut = true;
            break;
        }
        rows.push(row);
    }
    Ok((columns, rows, cut))
}

/// Reads the records the query string selects, as a message read would (newest first, 10 000 unless `limit` says
/// otherwise, at most 100 000), and runs one SELECT over them.
pub async fn run(State(s): S, a: Access, Path((c, name)): Path<(String, String)>, Query(mut q): Query<MessagesQuery>, Json(b): Json<Body>) -> R<Reply> {
    q.limit.get_or_insert(10_000);
    a.check(&c, crate::rbac::Resource::Topic, crate::rbac::Action::MessagesRead, &name)?;
    // Taken before the records are collected, so those waiting hold nothing.
    let _turn = RUNNING.acquire().await;
    // A turn is not held for as long as a scan can be made to take.
    let collected = tokio::time::timeout(COLLECT, collect_messages(&s, &a, &c, &name, q, MAX_RECORDS, true)).await;
    let (messages, done) = collected.map_err(|_| ApiError::bad_request(format!("the records took more than {COLLECT:?} to read; narrow the range or lower the limit")))??;
    let loaded = messages.len();
    let (columns, rows, cut) = isolated(&b.sql, as_rows(&messages)).await.map_err(ApiError::bad_request)?;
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
        assert_eq!(query(&as_rows(&messages), sql).unwrap(), (vec!["user".to_string(), "amount".into(), "source".into()], vec![vec![json!("bob"), json!(7), json!("web")]], false));
        assert_eq!(query(&as_rows(&messages), "SELECT count(*), max(offset) FROM messages").unwrap().1, [[json!(3), json!(2)]]);
    }

    #[test]
    fn runs_nothing_that_writes_and_reports_bad_sql() {
        let messages = [message(0, "{}")];
        assert_eq!(query(&as_rows(&messages), "DELETE FROM messages").unwrap_err(), DENIED);
        assert!(query(&as_rows(&messages), "SELEC 1").unwrap_err().contains("syntax error"));
        for sql in ["ATTACH DATABASE '/tmp/ottla-sql-test.db' AS x", "PRAGMA database_list", "SELECT load_extension('x')"] {
            assert_eq!(query(&as_rows(&messages), sql).unwrap_err(), DENIED, "{sql}");
        }
        assert!(query(&as_rows(&messages), "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5) SELECT sum(x) FROM c").is_ok());
        // Few rows of huge values are cut by weight, and no single value passes the cell limit.
        let (_, rows, cut) = query(&as_rows(&messages), "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100) SELECT printf('%.*c', 1000000, 'x') FROM c").unwrap();
        assert!(cut && rows.len() == MAX_ANSWER / 1_000_000);
        assert!(query(&as_rows(&messages), "SELECT printf('%.*c', 5000000, 'x')").is_err());
        let (_, rows, cut) = query(&as_rows(&messages), "SELECT replace(printf('%.*c', 1600000, 'x'), 'x', char(1)) UNION ALL SELECT replace(printf('%.*c', 1600001, 'x'), 'x', char(1))").unwrap();
        assert!(cut && rows.len() == 1);
        assert!(query(&as_rows(&messages), &format!("SELECT 1 AS {}", "n".repeat(MAX_NAMES + 1))).is_err());
        // A sort of more than memory holds fails; it does not go to disk.
        assert!(
            query(&as_rows(&messages), "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM (SELECT x, randomblob(200000) b FROM c ORDER BY b)")
                .unwrap_err()
                .contains("memory")
        );
    }
}
