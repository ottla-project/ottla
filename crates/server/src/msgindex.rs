//! `[message_index]`: an always-on full-text index of record keys and values, kept in a SQLite file.
//! Values are indexed as a reader with no extra rights would see them: decoded with the topic's own
//! schemas and masked by the cluster's rules. Each topic keeps its newest `max_records`.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use ottla_kafka::model::{MessageEvent, MessageQuery, Mode, Seek, Until};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::rbac::glob;
use crate::state::AppState;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexConfig {
    pub path: PathBuf,
    /// Cluster name glob.
    #[serde(default = "all")]
    pub clusters: String,
    /// Topic name glob; internal topics and names starting with `_` are never indexed.
    #[serde(default = "all")]
    pub topics: String,
    /// Newest records kept per topic.
    #[serde(default = "default_max")]
    pub max_records: u64,
    /// Bytes of key or value text indexed per record; the rest is not searched.
    #[serde(default = "default_bytes")]
    pub max_text_bytes: usize,
    #[serde(default = "default_interval")]
    pub interval_secs: u64,
}

fn all() -> String {
    "*".into()
}
fn default_max() -> u64 {
    1_000_000
}
fn default_bytes() -> usize {
    16 << 10
}
fn default_interval() -> u64 {
    10
}

/// Records read per partition per round.
const BATCH: i64 = 5_000;
/// Hits one search returns.
const MAX_HITS: usize = 50;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS positions (cluster TEXT, topic TEXT, partition INTEGER, next INTEGER, PRIMARY KEY (cluster, topic, partition));
CREATE TABLE IF NOT EXISTS records (id INTEGER PRIMARY KEY, cluster TEXT, topic TEXT, partition INTEGER, offset INTEGER, timestamp INTEGER, key TEXT, value TEXT);
CREATE INDEX IF NOT EXISTS records_age ON records (cluster, topic, timestamp, id);
CREATE VIRTUAL TABLE IF NOT EXISTS body USING fts5 (key, value, content = 'records', content_rowid = 'id', tokenize = 'trigram');
CREATE TRIGGER IF NOT EXISTS records_in AFTER INSERT ON records BEGIN INSERT INTO body (rowid, key, value) VALUES (new.id, new.key, new.value); END;
CREATE TRIGGER IF NOT EXISTS records_out AFTER DELETE ON records BEGIN INSERT INTO body (body, rowid, key, value) VALUES ('delete', old.id, old.key, old.value); END;
";

/// The open index; reopened when the configured path changes.
static DB: Mutex<Option<(PathBuf, Connection)>> = Mutex::new(None);

fn with_db<T>(path: &Path, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>) -> Result<T, String> {
    let mut held = DB.lock().unwrap_or_else(|e| e.into_inner());
    if held.as_ref().is_none_or(|(p, _)| p != path) {
        let db = Connection::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;").map_err(|e| e.to_string())?;
        db.execute_batch(SCHEMA).map_err(|e| e.to_string())?;
        *held = Some((path.to_path_buf(), db));
    }
    f(&mut held.as_mut().expect("opened above").1).map_err(|e| e.to_string())
}

async fn blocking<T: Send + 'static>(path: PathBuf, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static) -> Result<T, String> {
    tokio::task::spawn_blocking(move || with_db(&path, f)).await.map_err(|e| e.to_string())?
}

pub fn spawn(shared: crate::state::Shared) {
    tokio::spawn(async move {
        loop {
            let state = shared.get();
            let Some(cfg) = state.message_index.clone() else {
                drop(state);
                tokio::time::sleep(crate::stats::IDLE).await;
                continue;
            };
            let names: Vec<String> = state.configs().map(|c| c.name.clone()).filter(|n| glob(&cfg.clusters, n)).collect();
            for c in &names {
                if let Err(e) = round(&state, &cfg, c).await {
                    tracing::warn!("message index: {c}: {e}");
                }
            }
            drop(state);
            tokio::time::sleep(Duration::from_secs(cfg.interval_secs.max(1))).await;
        }
    });
}

fn cut(text: Option<String>, max: usize) -> Option<String> {
    text.map(|mut t| {
        if t.len() > max {
            let mut at = max;
            while !t.is_char_boundary(at) {
                at -= 1;
            }
            t.truncate(at);
        }
        t
    })
}

/// One pass over a cluster: new records of every indexed topic, then the topics no longer indexed dropped.
async fn round(s: &AppState, cfg: &IndexConfig, c: &str) -> Result<(), String> {
    let b = s.backend(c).await.map_err(|e| e.message().to_string())?;
    let names: Vec<String> = b.topic_names().await.map_err(|e| e.to_string())?.into_iter().filter(|t| !t.starts_with('_') && glob(&cfg.topics, t)).collect();
    let topics: Vec<_> = b.topics(&names).await.map_err(|e| e.to_string())?.into_iter().filter(|t| !t.internal).collect();
    let (cluster, kept) = (c.to_string(), topics.iter().map(|t| t.name.clone()).collect::<Vec<_>>());
    blocking(cfg.path.clone(), move |db| {
        let gone: Vec<String> = db
            .prepare("SELECT DISTINCT topic FROM positions WHERE cluster = ?1")?
            .query_map([&cluster], |r| r.get(0))?
            .collect::<Result<Vec<String>, _>>()?
            .into_iter()
            .filter(|t| !kept.contains(t))
            .collect();
        for t in gone {
            forget(db, &cluster, &t)?;
        }
        Ok(())
    })
    .await?;
    for t in topics {
        for p in &t.partitions {
            let (Some(start), Some(end)) = (p.start_offset, p.end_offset) else { continue };
            let (cluster, topic, id) = (c.to_string(), t.name.clone(), p.id);
            let stored = blocking(cfg.path.clone(), move |db| {
                db.query_row("SELECT next FROM positions WHERE cluster = ?1 AND topic = ?2 AND partition = ?3", params![cluster, topic, id], |r| r.get::<_, i64>(0)).optional()
            })
            .await?;
            if stored.is_some_and(|n| n > end) {
                // The topic was recreated or its records deleted past where we were: start it over.
                let (cluster, topic) = (c.to_string(), t.name.clone());
                blocking(cfg.path.clone(), move |db| forget(db, &cluster, &topic)).await?;
                break;
            }
            let next = stored.unwrap_or(start).max(start);
            if next >= end {
                continue;
            }
            let last = (next + BATCH - 1).min(end - 1);
            let decode = crate::api::index_decoders(s, c, &t.name);
            let query =
                MessageQuery { mode: Mode::Forward, partitions: vec![p.id], seek: Some(Seek::Offset(next)), until: Some(Until::Offset(last)), limit: BATCH as usize, filter: None, decode, full: true };
            let (tx, mut rx) = tokio::sync::mpsc::channel(256);
            let (b2, topic) = (b.clone(), t.name.clone());
            let read = tokio::spawn(async move { b2.messages(&topic, query, tx).await.map_err(|e| e.to_string()) });
            let mut rows = vec![];
            while let Some(e) = rx.recv().await {
                match e {
                    MessageEvent::Message(m) => rows.push((m.offset, m.timestamp, cut(m.key, cfg.max_text_bytes), cut(m.value, cfg.max_text_bytes))),
                    MessageEvent::Error(e) => return Err(e),
                    _ => {}
                }
            }
            read.await.map_err(|e| e.to_string())??;
            let (cluster, topic, max) = (c.to_string(), t.name.clone(), cfg.max_records);
            blocking(cfg.path.clone(), move |db| {
                let tx = db.transaction()?;
                {
                    let mut insert = tx.prepare_cached("INSERT INTO records (cluster, topic, partition, offset, timestamp, key, value) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)")?;
                    for (offset, ts, key, value) in &rows {
                        insert.execute(params![cluster, topic, id, offset, ts, key, value])?;
                    }
                }
                tx.execute("INSERT OR REPLACE INTO positions VALUES (?1, ?2, ?3, ?4)", params![cluster, topic, id, last + 1])?;
                let held: i64 = tx.query_row("SELECT count(*) FROM records WHERE cluster = ?1 AND topic = ?2", params![cluster, topic], |r| r.get(0))?;
                let over = held - max as i64;
                if over > 0 {
                    tx.execute("DELETE FROM records WHERE id IN (SELECT id FROM records WHERE cluster = ?1 AND topic = ?2 ORDER BY timestamp, id LIMIT ?3)", params![cluster, topic, over])?;
                }
                tx.commit()
            })
            .await?;
        }
    }
    Ok(())
}

fn forget(db: &Connection, cluster: &str, topic: &str) -> rusqlite::Result<()> {
    db.execute("DELETE FROM records WHERE cluster = ?1 AND topic = ?2", params![cluster, topic])?;
    db.execute("DELETE FROM positions WHERE cluster = ?1 AND topic = ?2", params![cluster, topic])?;
    Ok(())
}

#[derive(Debug, Serialize, PartialEq, schemars::JsonSchema)]
#[schemars(rename = "MessageHit")]
pub struct Hit {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    /// Text around the match: even items are context, odd items matched.
    pub snippet: Vec<String>,
}

/// Every word must appear (3 characters or more each, anywhere in the key or value), quoted so that
/// FTS5 syntax in it means nothing.
pub fn expression(q: &str) -> Result<String, String> {
    let words: Vec<&str> = q.split_whitespace().collect();
    if words.is_empty() {
        return Err("type something to search for".into());
    }
    if words.iter().any(|w| w.chars().count() < 3) {
        return Err("each word needs 3 characters or more".into());
    }
    Ok(words.iter().map(|w| format!("\"{}\"", w.replace('"', "\"\""))).collect::<Vec<_>>().join(" "))
}

const OPEN: char = '\u{1}';
const CLOSE: char = '\u{2}';

fn split(snippet: &str) -> Vec<String> {
    snippet.split([OPEN, CLOSE]).map(String::from).collect()
}

/// The newest matches in the topics the caller may read.
pub async fn search(path: PathBuf, cluster: String, topics: Vec<String>, q: &str) -> Result<Vec<Hit>, String> {
    let expr = expression(q)?;
    blocking(path, move |db| {
        let topics = serde_json::Value::from(topics).to_string();
        let mut stmt = db.prepare(&format!(
            "SELECT r.topic, r.partition, r.offset, r.timestamp, snippet(body, -1, '{OPEN}', '{CLOSE}', '…', 16)
             FROM body JOIN records r ON r.id = body.rowid
             WHERE body MATCH ?1 AND r.cluster = ?2 AND r.topic IN (SELECT value FROM json_each(?3))
             ORDER BY r.timestamp DESC LIMIT {MAX_HITS}"
        ))?;
        let hits =
            stmt.query_map(params![expr, cluster, topics], |r| Ok(Hit { topic: r.get(0)?, partition: r.get(1)?, offset: r.get(2)?, timestamp: r.get(3)?, snippet: split(&r.get::<_, String>(4)?) }))?;
        hits.collect()
    })
    .await
}

/// The topics of a cluster that have something indexed.
pub async fn indexed(path: PathBuf, cluster: String) -> Result<Vec<String>, String> {
    blocking(path, move |db| db.prepare("SELECT DISTINCT topic FROM positions WHERE cluster = ?1")?.query_map([cluster], |r| r.get(0))?.collect()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_are_quoted_and_must_be_long_enough() {
        assert_eq!(expression("order-17 \"x\" OR").unwrap_err(), "each word needs 3 characters or more");
        assert_eq!(expression("order-17 NEAR(a)").unwrap(), r#""order-17" "NEAR(a)""#);
        assert_eq!(expression("say\"hi").unwrap(), r#""say""hi""#);
        assert!(expression("  ").is_err());
    }

    #[test]
    fn finds_substrings_and_forgets_dropped_records() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        for (i, v) in [r#"{"id":"ord-4711","user":"amy"}"#, r#"{"id":"ord-4712","user":"bob"}"#].iter().enumerate() {
            tx.execute("INSERT INTO records (cluster, topic, partition, offset, timestamp, key, value) VALUES ('c', 't', 0, ?1, ?1, NULL, ?2)", params![i as i64, v]).unwrap();
        }
        tx.commit().unwrap();
        let find = |db: &Connection, q: &str| -> Vec<(i64, Vec<String>)> {
            let mut s =
                db.prepare(&format!("SELECT r.offset, snippet(body, -1, '{OPEN}', '{CLOSE}', '…', 16) FROM body JOIN records r ON r.id = body.rowid WHERE body MATCH ?1 ORDER BY r.offset")).unwrap();
            s.query_map([expression(q).unwrap()], |r| Ok((r.get(0)?, split(&r.get::<_, String>(1)?)))).unwrap().map(Result::unwrap).collect()
        };
        assert_eq!(find(&db, "4711").iter().map(|h| h.0).collect::<Vec<_>>(), [0]);
        assert_eq!(find(&db, "ord-47 bob")[0].0, 1);
        assert_eq!(find(&db, "AMY")[0].1.iter().skip(1).step_by(2).collect::<Vec<_>>(), ["amy"]);
        forget(&db, "c", "t").unwrap();
        assert!(find(&db, "4711").is_empty());
    }

    #[test]
    fn cuts_on_a_character_boundary() {
        assert_eq!(cut(Some("가나다".into()), 4), Some("가".into()));
        assert_eq!(cut(None, 4), None);
    }
}
