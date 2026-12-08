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
    /// Globs of the broker hosts to scrape. Brokers say themselves where they are, so with a password
    /// set and this left out, only hosts named in `bootstrap` or under its domain are sent it.
    #[serde(default)]
    pub hosts: Vec<String>,
}

fn default_path() -> String {
    "/metrics".into()
}

/// Past this a broker's scrape is cut, to bound memory.
const MAX_SERIES: usize = 50_000;
/// A longer answer is not read to its end.
const MAX_BODY: usize = 32 << 20;

/// A metric or label name as the text format allows it; anything else would not survive being written out again.
fn named(s: &str, colon: bool) -> bool {
    let ok = |c: char| c.is_ascii_alphanumeric() || c == '_' || (colon && c == ':');
    s.chars().next().is_some_and(|c| ok(c) && !c.is_ascii_digit()) && s.chars().all(ok)
}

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
            if let Some((name, ty)) = rest.split_once(' ').filter(|(name, _)| named(name, true) && out.types.len() < MAX_SERIES) {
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
    if !named(name, true) {
        return None;
    }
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
            if !named(key.trim(), false) {
                return None;
            }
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

/// The host of `host:port`.
fn host_of(authority: &str) -> &str {
    let a = authority.trim();
    a.strip_prefix('[').and_then(|v6| v6.split(']').next()).unwrap_or_else(|| a.rsplit_once(':').map_or(a, |(h, _)| h))
}

/// Whether a broker's host is one the operator named: by `hosts`, or else by `bootstrap`, as one of its
/// hosts or a name under the same domain.
fn named_host(cfg: &ScrapeConfig, bootstrap: &str, host: &str) -> bool {
    if !cfg.hosts.is_empty() {
        return cfg.hosts.iter().any(|g| crate::rbac::glob(g, host));
    }
    let domain = |h: &str| h.split_once('.').map(|(_, d)| d.to_ascii_lowercase()).filter(|d| d.contains('.') && h.parse::<std::net::IpAddr>().is_err());
    bootstrap.split(',').map(host_of).any(|b| b.eq_ignore_ascii_case(host) || domain(b).is_some_and(|d| Some(d) == domain(host)))
}

async fn fetch(client: &reqwest::Client, cfg: &ScrapeConfig, bootstrap: &str, host: &str) -> Result<String, String> {
    // The host comes from the broker: it is a name or an address, never more of a URL.
    let v6 = host.parse::<std::net::Ipv6Addr>().is_ok();
    if host.is_empty() || !(v6 || host.chars().all(|c| c.is_ascii_alphanumeric() || ".-_".contains(c))) {
        return Err(format!("{host:?} is not a host name"));
    }
    let named = named_host(cfg, bootstrap, host);
    if !cfg.hosts.is_empty() && !named {
        return Err(format!("{host} is not in metrics.hosts"));
    }
    let url = format!("{}://{}:{}{}", if cfg.tls { "https" } else { "http" }, if v6 { format!("[{host}]") } else { host.to_string() }, cfg.port, cfg.path);
    let mut req = client.get(&url);
    match &cfg.username {
        Some(user) if named => req = req.basic_auth(user, cfg.password.as_ref()),
        Some(_) => return Err(format!("{host} is not a bootstrap host or under its domain, so it is not sent the password; name it in metrics.hosts")),
        None => {}
    }
    let mut res = req.send().await.map_err(|e| format!("{url}: {e}"))?;
    if !res.status().is_success() {
        return Err(format!("{url}: {}", res.status()));
    }
    let mut body = vec![];
    while let Some(chunk) = res.chunk().await.map_err(|e| format!("{url}: {e}"))? {
        if body.len() + chunk.len() > MAX_BODY {
            return Err(format!("{url}: more than {} MiB", MAX_BODY >> 20));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

pub type Scraped = BTreeMap<i32, Arc<BrokerMetrics>>;

/// Scrapes every broker of the cluster; a broker that fails keeps its error and nothing else.
pub async fn run(state: &AppState, cluster: &str, brokers: &[ottla_kafka::model::Broker]) {
    let Ok(Some((cfg, store))) = state.scrape(cluster) else { return };
    // Redirects are not followed: they would carry the scrape, and its password, somewhere else.
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).redirect(reqwest::redirect::Policy::none()).build().unwrap_or_default();
    let bootstrap = state.configs().find(|c| c.name == cluster).map(|c| c.bootstrap.clone()).unwrap_or_default();
    let previous = store.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let scraped = futures_util::future::join_all(brokers.iter().map(async |b| {
        let m = match fetch(&client, cfg, &bootstrap, &b.host).await {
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
    fn names_that_would_not_survive_being_written_out_are_dropped() {
        let s = parse("# TYPE ok:1 gauge\n# TYPE bad\"x gauge\nok:1{a_b=\"1\"} 1\nevil\"}x 2\nq{bad\"key=\"1\"} 3\n1st 4\n");
        assert_eq!((s.series.len(), s.series[0].name.as_str(), s.types.len()), (1, "ok:1", 1));
    }

    #[test]
    fn the_password_goes_only_to_hosts_the_operator_named() {
        let cfg = |hosts: &[&str]| ScrapeConfig {
            port: 7071,
            path: default_path(),
            tls: false,
            username: Some("u".into()),
            password: Some("p".into()),
            hosts: hosts.iter().map(|h| h.to_string()).collect(),
        };
        let boot = "b1.kafka.example.com:9092, 10.0.0.5:9092,broker:9092";
        for (host, want) in [("b1.kafka.example.com", true), ("b7.kafka.example.com", true), ("10.0.0.5", true), ("broker", true), ("evil.example.com", false), ("10.0.0.6", false), ("broker2", false)]
        {
            assert_eq!(named_host(&cfg(&[]), boot, host), want, "{host}");
        }
        assert!(named_host(&cfg(&["*.internal"]), boot, "k1.internal") && !named_host(&cfg(&["*.internal"]), boot, "b1.kafka.example.com"));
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
