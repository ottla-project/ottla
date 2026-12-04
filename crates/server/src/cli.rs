//! The `ottla` command line: the server itself, its helpers, and a client for a running server's API.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(name = "ottla", version, about = "A web UI for Apache Kafka, and a client for it")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Run the server (the default). Reads $OTTLA_CONFIG or ottla.toml.
    Serve,
    /// Read a password from stdin and print its hash for [[auth.users]].
    HashPassword,
    /// Print a new API token and its hash for [[auth.tokens]].
    NewToken,
    /// Print the API's OpenAPI document.
    Openapi,
    /// Save a server as a context and make it current.
    Login {
        /// e.g. https://ottla.example.com
        url: String,
        /// Context name; the host when absent.
        #[arg(long)]
        name: Option<String>,
        /// API token; none when the server has auth off.
        #[arg(long, env = "OTTLA_TOKEN")]
        token: Option<String>,
        /// Cluster the other commands use when --cluster is absent.
        #[arg(long)]
        cluster: Option<String>,
    },
    /// List contexts, or switch to one.
    Context { name: Option<String> },
    /// List the clusters of the current context.
    Clusters(Out),
    /// List topics.
    Topics {
        #[command(flatten)]
        target: Target,
        /// Name contains.
        #[arg(short)]
        q: Option<String>,
    },
    /// Show a topic's partitions.
    Topic {
        name: String,
        #[command(flatten)]
        target: Target,
    },
    /// List consumer groups.
    Groups {
        #[command(flatten)]
        target: Target,
    },
    /// Show a group's offsets and lag.
    Group {
        id: String,
        #[command(flatten)]
        target: Target,
    },
    /// Print records, newest first unless --from-beginning or --follow.
    Consume {
        topic: String,
        #[command(flatten)]
        target: Target,
        #[arg(short = 'n', long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        from_beginning: bool,
        /// Keep printing new records until interrupted.
        #[arg(short, long)]
        follow: bool,
        /// CEL expression over key, value, headers, partition, offset, timestamp.
        #[arg(long)]
        filter: Option<String>,
        #[arg(long)]
        value_serde: Option<String>,
    },
    /// Write one record; the value comes from the argument or stdin.
    Produce {
        topic: String,
        value: Option<String>,
        #[command(flatten)]
        target: Target,
        #[arg(short, long)]
        key: Option<String>,
        #[arg(long)]
        value_serde: Option<String>,
    },
    /// Call any API path, e.g. `ottla api GET /clusters/local/acls`.
    Api {
        method: String,
        path: String,
        /// JSON body; `-` reads stdin.
        body: Option<String>,
    },
}

#[derive(clap::Args)]
pub struct Out {
    /// Print the API's JSON instead of a table.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
pub struct Target {
    #[arg(short, long, env = "OTTLA_CLUSTER")]
    cluster: Option<String>,
    #[command(flatten)]
    out: Out,
}

#[derive(Serialize, Deserialize, Default)]
struct Contexts {
    current: Option<String>,
    #[serde(default)]
    contexts: BTreeMap<String, Ctx>,
}

#[derive(Serialize, Deserialize, Clone)]
struct Ctx {
    url: String,
    token: Option<String>,
    cluster: Option<String>,
}

fn store_path() -> anyhow::Result<PathBuf> {
    if let Ok(p) = std::env::var("OTTLA_CONTEXTS") {
        return Ok(p.into());
    }
    let home = std::env::var("HOME").context("HOME is not set; set OTTLA_CONTEXTS to a file path")?;
    Ok(PathBuf::from(home).join(".config/ottla/contexts.toml"))
}

fn load() -> anyhow::Result<Contexts> {
    match std::fs::read_to_string(store_path()?) {
        Ok(text) => Ok(toml::from_str(&text)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Contexts::default()),
        Err(e) => Err(e.into()),
    }
}

fn save(c: &Contexts) -> anyhow::Result<()> {
    let path = store_path()?;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    // The file holds tokens.
    crate::auth::write_private(&path, toml::to_string(c)?.as_bytes())?;
    Ok(())
}

struct Client {
    ctx: Ctx,
    http: reqwest::Client,
}

impl Client {
    fn current() -> anyhow::Result<Self> {
        let all = load()?;
        let name = all.current.context("no context; run `ottla login <url>` first")?;
        let ctx = all.contexts.get(&name).cloned().with_context(|| format!("context {name} is gone; run `ottla context`"))?;
        Ok(Self { ctx, http: reqwest::Client::new() })
    }

    fn request(&self, method: &str, path: &str) -> anyhow::Result<reqwest::RequestBuilder> {
        let url = format!("{}/api{path}", self.ctx.url.trim_end_matches('/'));
        let r = self.http.request(method.to_uppercase().parse()?, url);
        Ok(match &self.ctx.token {
            Some(t) => r.bearer_auth(t),
            None => r,
        })
    }

    async fn send(&self, r: reqwest::RequestBuilder) -> anyhow::Result<reqwest::Response> {
        let reply = r.send().await.with_context(|| format!("cannot reach {}", self.ctx.url))?;
        if reply.status().is_success() {
            return Ok(reply);
        }
        let (status, text) = (reply.status(), reply.text().await.unwrap_or_default());
        let error = serde_json::from_str::<Value>(&text).ok().and_then(|v| v.get("error")?.as_str().map(str::to_string));
        bail!("{}", error.unwrap_or_else(|| if text.is_empty() { status.to_string() } else { format!("{status}: {text}") }))
    }

    async fn call(&self, method: &str, path: &str, body: Option<&Value>) -> anyhow::Result<Value> {
        let r = self.request(method, path)?;
        let text = self.send(if let Some(b) = body { r.json(b) } else { r }).await?.text().await?;
        Ok(if text.is_empty() { Value::Null } else { serde_json::from_str(&text).unwrap_or(Value::String(text)) })
    }

    async fn cluster(&self, t: &Target) -> anyhow::Result<String> {
        if let Some(c) = t.cluster.clone().or_else(|| self.ctx.cluster.clone()) {
            return Ok(seg(&c));
        }
        let all = self.call("GET", "/clusters", None).await?;
        match all.as_array().map(Vec::as_slice) {
            Some([only]) => Ok(seg(only["name"].as_str().unwrap_or_default())),
            _ => bail!("several clusters; pass --cluster or set one with `ottla login --cluster`"),
        }
    }
}

/// One URL path segment.
fn seg(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "-".into(),
        Value::String(s) => s.clone(),
        Value::Array(a) => a.iter().map(cell).collect::<Vec<_>>().join(","),
        other => other.to_string(),
    }
}

/// Rows as aligned columns; `columns` pairs a header with the JSON pointer of its value.
fn table(rows: &[Value], columns: &[(&str, &str)]) -> String {
    let mut lines: Vec<Vec<String>> = vec![columns.iter().map(|(h, _)| h.to_string()).collect()];
    lines.extend(rows.iter().map(|r| columns.iter().map(|(_, p)| r.pointer(p).map_or_else(|| "-".into(), cell)).collect()));
    let widths: Vec<usize> = (0..columns.len()).map(|i| lines.iter().map(|l| l[i].chars().count()).max().unwrap_or(0)).collect();
    lines.iter().map(|l| l.iter().zip(&widths).map(|(c, w)| format!("{c:<w$}")).collect::<Vec<_>>().join("  ").trim_end().to_string() + "\n").collect()
}

fn show(out: &Out, v: &Value, rows: &[Value], columns: &[(&str, &str)]) -> anyhow::Result<()> {
    if out.json {
        println!("{}", serde_json::to_string_pretty(v)?);
    } else {
        print!("{}", table(rows, columns));
    }
    Ok(())
}

fn list(v: &Value) -> &[Value] {
    v.as_array().or_else(|| v.get("items").and_then(Value::as_array)).map_or(&[], Vec::as_slice)
}

fn record_line(m: &Value) -> String {
    format!("{}\t{}\t{}\t{}\t{}", cell(&m["partition"]), cell(&m["offset"]), cell(&m["timestamp"]), cell(&m["key"]), cell(&m["value"]))
}

pub async fn run(command: Command) -> anyhow::Result<()> {
    match command {
        Command::Serve | Command::HashPassword | Command::NewToken | Command::Openapi => unreachable!("handled by main"),
        Command::Login { url, name, token, cluster } => {
            let name = name.or_else(|| reqwest::Url::parse(&url).ok()?.host_str().map(str::to_string)).context("not a URL")?;
            let client = Client { ctx: Ctx { url, token, cluster }, http: reqwest::Client::new() };
            let clusters = client.call("GET", "/clusters", None).await?;
            let mut all = load()?;
            all.contexts.insert(name.clone(), client.ctx);
            all.current = Some(name.clone());
            save(&all)?;
            println!("context {name}: {} cluster(s)", list(&clusters).len());
        }
        Command::Context { name } => {
            let mut all = load()?;
            if let Some(name) = name {
                if !all.contexts.contains_key(&name) {
                    bail!("no context named {name}");
                }
                all.current = Some(name);
                save(&all)?;
            }
            for (name, c) in &all.contexts {
                println!("{} {name}\t{}", if all.current.as_deref() == Some(name) { "*" } else { " " }, c.url);
            }
        }
        Command::Clusters(out) => {
            let v = Client::current()?.call("GET", "/clusters", None).await?;
            show(&out, &v, list(&v), &[("NAME", "/name"), ("BOOTSTRAP", "/bootstrap")])?;
        }
        Command::Topics { target, q } => {
            let c = Client::current()?;
            let path = format!("/clusters/{}/topics?size=1000&q={}", c.cluster(&target).await?, seg(&q.unwrap_or_default()));
            let v = c.call("GET", &path, None).await?;
            show(&target.out, &v, list(&v), &[("NAME", "/name"), ("PARTITIONS", "/partitions"), ("REPLICAS", "/replicationFactor"), ("OUT-OF-SYNC", "/outOfSyncReplicas"), ("MESSAGES", "/messages")])?;
        }
        Command::Topic { name, target } => {
            let c = Client::current()?;
            let v = c.call("GET", &format!("/clusters/{}/topics/{}", c.cluster(&target).await?, seg(&name)), None).await?;
            show(
                &target.out,
                &v,
                list(&v["partitions"]),
                &[("PARTITION", "/id"), ("LEADER", "/leader"), ("REPLICAS", "/replicas"), ("ISR", "/isr"), ("START", "/startOffset"), ("END", "/endOffset")],
            )?;
        }
        Command::Groups { target } => {
            let c = Client::current()?;
            let v = c.call("GET", &format!("/clusters/{}/groups", c.cluster(&target).await?), None).await?;
            show(&target.out, &v, list(&v), &[("GROUP", "/id"), ("TYPE", "/groupType"), ("STATE", "/state"), ("COORDINATOR", "/coordinator")])?;
        }
        Command::Group { id, target } => {
            let c = Client::current()?;
            let v = c.call("GET", &format!("/clusters/{}/groups/{}", c.cluster(&target).await?, seg(&id)), None).await?;
            show(&target.out, &v, list(&v["offsets"]), &[("TOPIC", "/topic"), ("PARTITION", "/partition"), ("OFFSET", "/offset"), ("END", "/endOffset"), ("LAG", "/lag")])?;
        }
        Command::Consume { topic, target, limit, from_beginning, follow, filter, value_serde } => {
            let c = Client::current()?;
            let mode = if follow {
                "tailing"
            } else if from_beginning {
                "forward"
            } else {
                "backward"
            };
            let mut query = vec![("mode", mode.to_string()), ("limit", limit.to_string())];
            query.extend(filter.map(|f| ("filter", f)));
            query.extend(value_serde.map(|s| ("valueSerde", s)));
            let r = c.request("GET", &format!("/clusters/{}/topics/{}/messages", c.cluster(&target).await?, seg(&topic)))?.query(&query);
            let mut reply = c.send(r).await?;
            // Server-sent events: "event: <name>" then "data: <json>", blank line between.
            let (mut buf, mut event, mut out) = (Vec::new(), String::new(), std::io::stdout().lock());
            while let Some(chunk) = reply.chunk().await? {
                buf.extend_from_slice(&chunk);
                while let Some(end) = buf.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=end).collect();
                    let line = String::from_utf8_lossy(&line);
                    let line = line.trim_end();
                    if let Some(name) = line.strip_prefix("event: ") {
                        event = name.to_string();
                    } else if let Some(data) = line.strip_prefix("data: ") {
                        let v: Value = serde_json::from_str(data).unwrap_or_default();
                        match event.as_str() {
                            "message" if target.out.json => writeln!(out, "{data}")?,
                            "message" => writeln!(out, "{}", record_line(&v))?,
                            "error" => bail!("{}", cell(&v["error"])),
                            _ => {}
                        }
                    }
                }
            }
        }
        Command::Produce { topic, value, target, key, value_serde } => {
            let c = Client::current()?;
            let value = match value {
                Some(v) => v,
                None => {
                    let mut text = String::new();
                    std::io::stdin().read_to_string(&mut text)?;
                    text.trim_end_matches('\n').to_string()
                }
            };
            let mut body = json!({ "key": key, "value": value });
            if let Some(s) = value_serde {
                body["valueSerde"] = s.into();
            }
            let v = c.call("POST", &format!("/clusters/{}/topics/{}/messages", c.cluster(&target).await?, seg(&topic)), Some(&body)).await?;
            println!("partition {} offset {}", v["partition"], v["offset"]);
        }
        Command::Api { method, path, body } => {
            let body = match body.as_deref() {
                Some("-") => {
                    let mut text = String::new();
                    std::io::stdin().read_to_string(&mut text)?;
                    Some(serde_json::from_str(&text).context("stdin is not JSON")?)
                }
                Some(text) => Some(serde_json::from_str(text).context("the body is not JSON")?),
                None => None,
            };
            let v = Client::current()?.call(&method, &path, body.as_ref()).await?;
            match v {
                Value::Null => {}
                Value::String(s) => println!("{s}"),
                v => println!("{}", serde_json::to_string_pretty(&v)?),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_align_and_segments_escape() {
        let rows = [json!({ "name": "orders", "n": 3, "r": [1, 2] }), json!({ "name": "a", "n": null })];
        assert_eq!(table(&rows, &[("NAME", "/name"), ("N", "/n"), ("R", "/r")]), "NAME    N  R\norders  3  1,2\na       -  -\n");
        assert_eq!(seg("a b/c.d"), "a%20b%2Fc.d");
    }

    #[test]
    fn parses_the_commands() {
        let cli = Cli::try_parse_from(["ottla", "consume", "orders", "-c", "local", "-n", "5", "--follow"]).unwrap();
        assert!(matches!(cli.command, Some(Command::Consume { limit: 5, follow: true, .. })));
        assert!(Cli::try_parse_from(["ottla"]).unwrap().command.is_none());
    }
}
