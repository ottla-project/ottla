//! Scrapes the brokers' Prometheus endpoints (a JMX exporter, usually) on the stats interval.
//!
//! The series are re-exposed on `/metrics` with `cluster` and `broker` labels, and the brokers'
//! byte rates are picked out of them for the UI.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// `[clusters.metrics]`: every broker is scraped at its own host.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScrapeConfig {
    pub port: u16,
    #[serde(default = "default_path")]
    pub path: String,
    /// HTTPS instead of HTTP.
    #[serde(default)]
    pub tls: bool,
    /// Basic auth.
    pub username: Option<String>,
    pub password: Option<String>,
}

fn default_path() -> String {
    "/metrics".into()
}

/// Past this a broker's scrape is cut, to bound memory.
const MAX_SERIES: usize = 50_000;

#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub name: String,
    pub labels: Vec<(String, String)>,
    pub value: f64,
}

#[derive(Debug, Default)]
pub struct Scrape {
    /// From `# TYPE` lines, by metric name.
    pub types: HashMap<String, String>,
    pub series: Vec<Series>,
}

/// The Prometheus text format; lines that do not parse are skipped.
pub fn parse(text: &str) -> Scrape {
    let mut out = Scrape::default();
    for line in text.lines().map(str::trim) {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            if let Some((name, ty)) = rest.split_once(' ') {
                out.types.insert(name.to_string(), ty.trim().to_string());
            }
        } else if !line.is_empty() && !line.starts_with('#') && out.series.len() < MAX_SERIES {
            out.series.extend(series(line));
        }
    }
    out
}

fn series(line: &str) -> Option<Series> {
    let name_end = line.find(|c: char| c == '{' || c.is_whitespace())?;
    let (name, mut rest) = line.split_at(name_end);
    let mut labels = vec![];
    if let Some(body) = rest.strip_prefix('{') {
        rest = body;
        loop {
            rest = rest.trim_start_matches([',', ' ']);
            if let Some(after) = rest.strip_prefix('}') {
                rest = after;
                break;
            }
            let (key, after) = rest.split_once('=')?;
            let mut chars = after.strip_prefix('"')?.char_indices();
            let mut value = String::new();
            let end = loop {
                match chars.next()? {
                    (i, '"') => break i,
                    (_, '\\') => value.push(match chars.next()?.1 {
                        'n' => '\n',
                        c => c,
                    }),
                    (_, c) => value.push(c),
                }
            };
            labels.push((key.trim().to_string(), value));
            rest = &after[end + 2..];
        }
    }
    // A timestamp may follow the value.
    let value = rest.split_whitespace().next()?.parse().ok()?;
    Some(Series { name: name.to_string(), labels, value })
}

/// What one broker answered last.
#[derive(Debug, Default)]
pub struct BrokerMetrics {
    pub error: Option<String>,
    pub scrape: Scrape,
    pub bytes_in_per_sec: Option<f64>,
    pub bytes_out_per_sec: Option<f64>,
    /// Byte counters as of this scrape, for the next one's rate.
    counters: Option<(Instant, [Option<f64>; 2])>,
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BrokerSummary {
    broker: i32,
    error: Option<String>,
    series: usize,
    bytes_in_per_sec: Option<f64>,
    bytes_out_per_sec: Option<f64>,
}

impl From<Scrape> for BrokerMetrics {
    fn from(scrape: Scrape) -> Self {
        Self { scrape, ..Default::default() }
    }
}

impl BrokerMetrics {
    pub fn summary(&self, broker: i32) -> BrokerSummary {
        BrokerSummary { broker, error: self.error.clone(), series: self.scrape.series.len(), bytes_in_per_sec: self.bytes_in_per_sec, bytes_out_per_sec: self.bytes_out_per_sec }
    }
}

/// A broker's total bytes in ([0]) or out ([1]), as a one-minute rate or as a counter.
/// Exporter rules name it differently: `kafka_server_BrokerTopicMetrics_OneMinuteRate{name="BytesInPerSec"}`
/// by default, `kafka_server_brokertopicmetrics_bytesin_total` with the usual rule files.
fn io(s: &Series) -> Option<(usize, bool, f64)> {
    let label = |k: &str| s.labels.iter().find(|(key, _)| key == k).map(|(_, v)| v.as_str());
    if label("topic").is_some() {
        return None;
    }
    let key = format!("{}{}", s.name, label("name").unwrap_or_default()).to_lowercase().replace('_', "");
    let at = key.find("brokertopicmetrics")?;
    let direction = ["bytesin", "bytesout"].iter().position(|d| key[at..].contains(d) && !["replication", "reassignment"].iter().any(|x| key.contains(&format!("{x}{d}"))))?;
    let name = s.name.to_lowercase();
    if name.ends_with("oneminuterate") {
        Some((direction, true, s.value))
    } else if name.ends_with("total") || name.ends_with("count") {
        Some((direction, false, s.value))
    } else {
        None
    }
}

fn rates(scrape: Scrape, at: Instant, previous: Option<&BrokerMetrics>) -> BrokerMetrics {
    let (mut rate, mut counter) = ([None; 2], [None; 2]);
    for (direction, is_rate, v) in scrape.series.iter().filter_map(io) {
        *(if is_rate { &mut rate[direction] } else { &mut counter[direction] }) = Some(v);
    }
    let before = previous.and_then(|p| p.counters);
    let per_sec = |d: usize| {
        rate[d].or_else(|| {
            let (then, old) = before?;
            let secs = at.duration_since(then).as_secs_f64();
            // A counter that went down is a restarted broker.
            Some((counter[d]? - old[d]?) / secs).filter(|r| secs > 0.0 && *r >= 0.0)
        })
    };
    BrokerMetrics { error: None, bytes_in_per_sec: per_sec(0), bytes_out_per_sec: per_sec(1), counters: Some((at, counter)), scrape }
}

async fn fetch(client: &reqwest::Client, cfg: &ScrapeConfig, host: &str) -> Result<String, String> {
    let url = format!("{}://{host}:{}{}", if cfg.tls { "https" } else { "http" }, cfg.port, cfg.path);
    let mut req = client.get(&url);
    if let Some(user) = &cfg.username {
        req = req.basic_auth(user, cfg.password.as_ref());
    }
    let res = req.send().await.map_err(|e| format!("{url}: {e}"))?;
    if !res.status().is_success() {
        return Err(format!("{url}: {}", res.status()));
    }
    res.text().await.map_err(|e| format!("{url}: {e}"))
}

pub type Scraped = BTreeMap<i32, Arc<BrokerMetrics>>;

/// Scrapes every broker of the cluster; a broker that fails keeps its error and nothing else.
pub async fn run(state: &AppState, cluster: &str, brokers: &[ottla_kafka::model::Broker]) {
    let Ok(Some((cfg, store))) = state.scrape(cluster) else { return };
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap_or_default();
    let previous = store.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let scraped = futures_util::future::join_all(brokers.iter().map(async |b| {
        let m = match fetch(&client, cfg, &b.host).await {
            Ok(text) => rates(parse(&text), Instant::now(), previous.get(&b.id).map(Arc::as_ref)),
            Err(e) => BrokerMetrics { error: Some(e), ..Default::default() },
        };
        (b.id, Arc::new(m))
    }))
    .await;
    *store.lock().unwrap_or_else(|e| e.into_inner()) = scraped.into_iter().collect();
}

/// The cluster's byte rates in and out: the sum over the brokers that report one.
pub fn totals(scraped: &Scraped) -> [Option<f64>; 2] {
    let sum = |f: fn(&BrokerMetrics) -> Option<f64>| scraped.values().filter_map(|m| f(m)).reduce(|a, b| a + b);
    [sum(|m| m.bytes_in_per_sec), sum(|m| m.bytes_out_per_sec)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_text_format() {
        let s = parse("# HELP a help\n# TYPE a counter\na 1\nb{x=\"1\", y=\"q\\\"\\\\\\nz\",} 2.5 1700000000000\nc{} +Inf\nbroken{x=1} 3\n\nd NaN\n");
        assert_eq!(s.types["a"], "counter");
        let names: Vec<&str> = s.series.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["a", "b", "c", "d"]);
        assert_eq!(s.series[1], Series { name: "b".into(), labels: vec![("x".into(), "1".into()), ("y".into(), "q\"\\\nz".into())], value: 2.5 });
        assert!(s.series[2].value.is_infinite() && s.series[3].value.is_nan());
    }

    #[test]
    fn byte_rates_come_from_a_rate_or_from_counter_growth() {
        let direct = parse(
            "kafka_server_BrokerTopicMetrics_OneMinuteRate{name=\"BytesInPerSec\"} 10\nkafka_server_BrokerTopicMetrics_OneMinuteRate{name=\"BytesInPerSec\",topic=\"t\"} 4\nkafka_server_BrokerTopicMetrics_OneMinuteRate{name=\"ReplicationBytesInPerSec\"} 99\nkafka_server_BrokerTopicMetrics_FifteenMinuteRate{name=\"BytesOutPerSec\"} 7\n",
        );
        let m = rates(direct, Instant::now(), None);
        assert_eq!((m.bytes_in_per_sec, m.bytes_out_per_sec), (Some(10.0), None));

        let t0 = Instant::now();
        let counters = |i: u32, o: u32| {
            parse(&format!("kafka_server_brokertopicmetrics_bytesin_total {i}\nkafka_server_brokertopicmetrics_bytesout_total {o}\nkafka_server_brokertopicmetrics_bytesin_total{{topic=\"t\"}} 1\n"))
        };
        let first = rates(counters(100, 500), t0, None);
        assert_eq!((first.bytes_in_per_sec, first.bytes_out_per_sec), (None, None));
        let second = rates(counters(160, 20), t0 + Duration::from_secs(30), Some(&first));
        // Out went down: the broker restarted, so no rate this round.
        assert_eq!((second.bytes_in_per_sec, second.bytes_out_per_sec), (Some(2.0), None));

        let scraped: Scraped = [(1, Arc::new(second)), (2, Arc::new(BrokerMetrics { bytes_in_per_sec: Some(3.0), ..Default::default() }))].into();
        assert_eq!(totals(&scraped), [Some(5.0), None]);
    }
}
