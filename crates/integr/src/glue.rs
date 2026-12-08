//! AWS Glue Schema Registry: its JSON API signed with SigV4, behind the same calls as the Confluent one.
//! A Glue schema is a subject; a schema version's UUID is given a small number for the calls that want one.

use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::schema_registry::{Compatibility, NewSchema, SchemaVersion};
use crate::{Error, Result};

fn default_registry() -> String {
    "default-registry".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct GlueConfig {
    pub region: String,
    #[serde(default = "default_registry")]
    pub registry: String,
    /// Left out, the keys come from AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN.
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    /// Instead of `https://glue.<region>.amazonaws.com`: a VPC endpoint or a stand-in.
    pub endpoint: Option<String>,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn hmac(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let inner = Sha256::new().chain_update(k.map(|b| b ^ 0x36)).chain_update(msg).finalize();
    Sha256::new().chain_update(k.map(|b| b ^ 0x5c)).chain_update(inner).finalize().to_vec()
}

/// `20260102T030405Z` for seconds since the epoch.
fn amz_date(secs: u64) -> String {
    let (days, rem) = ((secs / 86400) as i64, secs % 86400);
    // Civil date from a day count (Howard Hinnant's algorithm).
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z", rem / 3600, rem % 3600 / 60, rem % 60)
}

pub struct Keys<'a> {
    pub id: &'a str,
    pub secret: &'a str,
    pub token: Option<&'a str>,
}

/// The `Authorization` header of one Glue call.
pub fn authorization(keys: &Keys, region: &str, host: &str, target: &str, body: &str, date: &str) -> String {
    let mut headers = vec![("content-type", CONTENT_TYPE), ("host", host), ("x-amz-date", date), ("x-amz-target", target)];
    if let Some(t) = keys.token {
        headers.insert(3, ("x-amz-security-token", t));
    }
    let signed = headers.iter().map(|h| h.0).collect::<Vec<_>>().join(";");
    let canonical = format!("POST\n/\n\n{}\n{signed}\n{}", headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect::<String>(), hex(&Sha256::digest(body)));
    let scope = format!("{}/{region}/glue/aws4_request", &date[..8]);
    let to_sign = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{}", hex(&Sha256::digest(canonical)));
    let key = [&date[..8], region, "glue", "aws4_request"].iter().fold(format!("AWS4{}", keys.secret).into_bytes(), |k, part| hmac(&k, part.as_bytes()));
    format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}", keys.id, hex(&hmac(&key, to_sign.as_bytes())))
}

const CONTENT_TYPE: &str = "application/x-amz-json-1.1";

/// The most a compressed payload may inflate to; one that would be larger is not decoded.
const MAX_INFLATED: u64 = 16 << 20;
/// Schema versions known by number only because a record named them. Records can name anything.
const MAX_FROM_RECORDS: usize = 10_000;

/// What follows the header of a framed message, inflated only when asked for.
#[derive(Debug, PartialEq)]
pub struct Payload<'a> {
    zlib: bool,
    raw: &'a [u8],
}

impl Payload<'_> {
    pub fn bytes(&self) -> Option<std::borrow::Cow<'_, [u8]>> {
        if !self.zlib {
            return Some(self.raw.into());
        }
        let mut out = vec![];
        flate2::read::ZlibDecoder::new(self.raw).take(MAX_INFLATED + 1).read_to_end(&mut out).ok()?;
        (out.len() as u64 <= MAX_INFLATED).then_some(out.into())
    }
}

/// Glue's framing of a message: `3`, a compression byte (0 none, 5 zlib), the schema version's UUID.
pub fn split(b: &[u8]) -> Option<(String, Payload<'_>)> {
    if b.len() < 18 || b[0] != 3 || ![0, 5].contains(&b[1]) {
        return None;
    }
    let h = hex(&b[2..18]);
    let uuid = format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]);
    Some((uuid, Payload { zlib: b[1] == 5, raw: &b[18..] }))
}

pub fn frame(uuid: &str, payload: &[u8]) -> Option<Vec<u8>> {
    let h: Vec<u8> = uuid.bytes().filter(|b| *b != b'-').collect();
    if h.len() != 32 {
        return None;
    }
    let mut out = vec![3, 0];
    for pair in h.chunks(2) {
        out.push(u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?);
    }
    out.extend_from_slice(payload);
    Some(out)
}

pub struct Glue {
    client: reqwest::Client,
    cfg: GlueConfig,
    url: String,
    ids: Mutex<Ids>,
}

/// Version UUIDs and the numbers they were given.
#[derive(Default)]
struct Ids {
    of: HashMap<String, u32>,
    uuid: HashMap<u32, String>,
    last: u32,
    /// Numbers given because a record named the version, oldest first. Records can name anything, so past
    /// [`MAX_FROM_RECORDS`] the oldest is forgotten; one the registry answered for stays.
    loose: VecDeque<u32>,
}

impl Ids {
    fn number(&mut self, uuid: &str, vouched: bool) -> u32 {
        if let Some(id) = self.of.get(uuid).copied() {
            if vouched {
                self.loose.retain(|x| *x != id);
            }
            return id;
        }
        self.last = self.last.wrapping_add(1).max(1);
        let id = self.last;
        self.of.insert(uuid.to_string(), id);
        self.uuid.insert(id, uuid.to_string());
        if !vouched {
            self.loose.push_back(id);
            if let Some(old) = (self.loose.len() > MAX_FROM_RECORDS).then(|| self.loose.pop_front()).flatten() {
                self.uuid.remove(&old).map(|u| self.of.remove(&u));
            }
        }
        id
    }
}

fn str_of(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap_or_default().to_string()
}

impl Glue {
    pub fn new(cfg: &GlueConfig) -> Self {
        let url = cfg.endpoint.clone().unwrap_or_else(|| format!("https://glue.{}.amazonaws.com", cfg.region)).trim_end_matches('/').to_string();
        Self { client: reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default(), cfg: cfg.clone(), url, ids: Mutex::default() }
    }

    /// The number of a schema version a record names.
    pub fn number(&self, uuid: &str) -> u32 {
        self.ids.lock().unwrap_or_else(|e| e.into_inner()).number(uuid, false)
    }

    /// The number of a schema version the registry itself named.
    fn numbered(&self, uuid: &str) -> u32 {
        self.ids.lock().unwrap_or_else(|e| e.into_inner()).number(uuid, true)
    }

    async fn call(&self, op: &str, body: Value) -> Result<Value> {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let id = self.cfg.access_key_id.clone().or_else(|| env("AWS_ACCESS_KEY_ID"));
        let secret = self.cfg.secret_access_key.clone().or_else(|| env("AWS_SECRET_ACCESS_KEY"));
        let (Some(id), Some(secret)) = (id, secret) else {
            return Err(Error::Transport("Glue: no AWS keys; set access_key_id and secret_access_key, or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY".into()));
        };
        let token = self.cfg.session_token.clone().or_else(|| if self.cfg.access_key_id.is_none() { env("AWS_SESSION_TOKEN") } else { None });
        let host = self.url.split("://").nth(1).unwrap_or(&self.url);
        let (target, body) = (format!("AWSGlue.{op}"), body.to_string());
        let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()));
        let auth = authorization(&Keys { id: &id, secret: &secret, token: token.as_deref() }, &self.cfg.region, host, &target, &body, &date);
        let mut req = self.client.post(&self.url).header("content-type", CONTENT_TYPE).header("x-amz-date", &date).header("x-amz-target", &target).header("authorization", auth);
        if let Some(t) = &token {
            req = req.header("x-amz-security-token", t);
        }
        let res = req.body(body).send().await.map_err(|e| Error::Transport(format!("{}: {e}", self.url)))?;
        let status = res.status();
        let text = res.text().await.map_err(|e| Error::Transport(e.to_string()))?;
        let v: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if status.is_success() {
            return Ok(v);
        }
        let kind = str_of(&v, "__type");
        let message = v["Message"].as_str().or(v["message"].as_str()).map_or_else(|| if kind.is_empty() { status.to_string() } else { kind.clone() }, str::to_string);
        Err(Error::Status { status: if kind.ends_with("EntityNotFoundException") { 404 } else { status.as_u16() }, message })
    }

    fn schema_id(&self, subject: &str) -> Value {
        json!({ "RegistryName": self.cfg.registry, "SchemaName": subject })
    }

    /// Every page of a listing.
    async fn all(&self, op: &str, mut body: Value) -> Result<Vec<Value>> {
        let mut out = vec![];
        loop {
            let mut page = self.call(op, body.clone()).await?;
            out.extend(page["Schemas"].as_array_mut().map(std::mem::take).unwrap_or_default());
            match page["NextToken"].as_str() {
                Some(t) if !t.is_empty() => body["NextToken"] = json!(t),
                _ => return Ok(out),
            }
        }
    }

    pub async fn subjects(&self) -> Result<Vec<String>> {
        Ok(self.all("ListSchemas", json!({ "RegistryId": { "RegistryName": self.cfg.registry } })).await?.iter().map(|s| str_of(s, "SchemaName")).collect())
    }

    pub async fn versions(&self, subject: &str) -> Result<Vec<i32>> {
        let mut out: Vec<i32> = self.all("ListSchemaVersions", json!({ "SchemaId": self.schema_id(subject) })).await?.iter().filter_map(|v| Some(v["VersionNumber"].as_i64()? as i32)).collect();
        out.sort_unstable();
        Ok(out)
    }

    fn version_of(&self, subject: &str, v: &Value) -> SchemaVersion {
        let uuid = str_of(v, "SchemaVersionId");
        SchemaVersion {
            subject: subject.to_string(),
            version: v["VersionNumber"].as_i64().unwrap_or(0) as i32,
            id: self.numbered(&uuid),
            schema_type: str_of(v, "DataFormat"),
            schema: str_of(v, "SchemaDefinition"),
            references: vec![],
            uuid: Some(uuid),
        }
    }

    pub async fn version(&self, subject: &str, version: &str) -> Result<SchemaVersion> {
        let number = match version.parse::<i64>() {
            Ok(n) => json!({ "VersionNumber": n }),
            Err(_) => json!({ "LatestVersion": true }),
        };
        Ok(self.version_of(subject, &self.call("GetSchemaVersion", json!({ "SchemaId": self.schema_id(subject), "SchemaVersionNumber": number })).await?))
    }

    pub async fn by_id(&self, id: u32) -> Result<NewSchema> {
        let uuid = self.ids.lock().unwrap_or_else(|e| e.into_inner()).uuid.get(&id).cloned().ok_or(Error::Status { status: 404, message: format!("schema {id}") })?;
        let v = self.call("GetSchemaVersion", json!({ "SchemaVersionId": uuid })).await?;
        self.numbered(&uuid);
        Ok(NewSchema { schema_type: str_of(&v, "DataFormat"), schema: str_of(&v, "SchemaDefinition"), references: vec![] })
    }

    /// A new version of the schema, or the schema itself when there is none yet.
    pub async fn register(&self, subject: &str, schema: &NewSchema) -> Result<u32> {
        let v = match self.call("RegisterSchemaVersion", json!({ "SchemaId": self.schema_id(subject), "SchemaDefinition": schema.schema })).await {
            Err(Error::Status { status: 404, .. }) => {
                let body = json!({ "RegistryId": { "RegistryName": self.cfg.registry }, "SchemaName": subject, "DataFormat": schema.schema_type, "Compatibility": "BACKWARD", "SchemaDefinition": schema.schema });
                self.call("CreateSchema", body).await?
            }
            r => r?,
        };
        let uuid = str_of(&v, "SchemaVersionId");
        // Glue takes an incompatible version and marks it failed instead of refusing it.
        let status = match v["Status"].as_str().or(v["SchemaVersionStatus"].as_str()) {
            Some("PENDING") | None => str_of(&self.call("GetSchemaVersion", json!({ "SchemaVersionId": uuid })).await?, "Status"),
            Some(s) => s.to_string(),
        };
        if status == "FAILURE" {
            return Err(Error::Status { status: 409, message: format!("Glue marked the version as failed: it is not compatible with the schema's {subject} earlier versions") });
        }
        Ok(self.numbered(&uuid))
    }

    /// Glue only says whether a definition is well formed; compatibility is decided when it is registered.
    pub async fn check(&self, schema: &NewSchema) -> Result<Compatibility> {
        let v = self.call("CheckSchemaVersionValidity", json!({ "DataFormat": schema.schema_type, "SchemaDefinition": schema.schema })).await?;
        let valid = v["Valid"].as_bool().unwrap_or(false);
        let note = if valid { "Glue checked only that the schema is well formed; it decides compatibility when the version is registered".to_string() } else { str_of(&v, "Error") };
        Ok(Compatibility { is_compatible: valid, messages: vec![note] })
    }

    pub async fn delete_subject(&self, subject: &str) -> Result<()> {
        self.call("DeleteSchema", json!({ "SchemaId": self.schema_id(subject) })).await.map(drop)
    }

    pub async fn delete_version(&self, subject: &str, version: i32) -> Result<()> {
        let v = self.call("DeleteSchemaVersions", json!({ "SchemaId": self.schema_id(subject), "Versions": version.to_string() })).await?;
        match v["SchemaVersionErrors"].as_array().and_then(|e| e.first()) {
            Some(e) => Err(Error::Status { status: 409, message: str_of(&e["ErrorDetails"], "ErrorMessage") }),
            None => Ok(()),
        }
    }

    pub async fn compatibility(&self, subject: &str) -> Result<String> {
        // Glue says _ALL where the Confluent registry, and so the rest of ottla, says _TRANSITIVE.
        Ok(str_of(&self.call("GetSchema", json!({ "SchemaId": self.schema_id(subject) })).await?, "Compatibility").replace("_ALL", "_TRANSITIVE"))
    }

    pub async fn set_compatibility(&self, subject: &str, level: &str) -> Result<()> {
        self.call("UpdateSchema", json!({ "SchemaId": self.schema_id(subject), "Compatibility": level.replace("_TRANSITIVE", "_ALL") })).await.map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The signatures are botocore's SigV4Auth for the same request.
    #[test]
    fn signs_as_botocore_does() {
        let sign = |token| {
            authorization(
                &Keys { id: "AKIDEXAMPLE", secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", token },
                "eu-west-1",
                "glue.eu-west-1.amazonaws.com",
                "AWSGlue.ListSchemas",
                r#"{"RegistryId":{"RegistryName":"r1"}}"#,
                "20260102T030405Z",
            )
        };
        assert!(sign(None).ends_with("SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature=a0d1a027f424a7e7cab7b299c9b5691f6a5454e2a1204811ee10918be15b5854"), "{}", sign(None));
        assert!(sign(Some("TOKEN/abc==")).ends_with("x-amz-security-token;x-amz-target, Signature=d223ba4ed6091193d7296bba163f6e90f287c78e4af4d1736d9624e46803be3d"));
    }

    /// The calls moto does not answer: listings in pages, and a version Glue will not delete.
    #[tokio::test]
    async fn lists_every_page() {
        use axum::http::HeaderMap;
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(|h: HeaderMap, b: String| async move {
                let b: Value = serde_json::from_str(&b).unwrap();
                assert!(h["authorization"].to_str().unwrap().starts_with("AWS4-HMAC-SHA256 Credential=k/"));
                axum::Json(match (h["x-amz-target"].to_str().unwrap(), b["NextToken"].as_str()) {
                    ("AWSGlue.ListSchemas", None) => json!({ "Schemas": [{ "SchemaName": "a" }], "NextToken": "n" }),
                    ("AWSGlue.ListSchemas", _) => json!({ "Schemas": [{ "SchemaName": "b" }] }),
                    ("AWSGlue.ListSchemaVersions", _) => json!({ "Schemas": [{ "VersionNumber": 2 }, { "VersionNumber": 1 }] }),
                    _ => json!({ "SchemaVersionErrors": [{ "VersionNumber": 1, "ErrorDetails": { "ErrorMessage": "a checkpoint version" } }] }),
                })
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Some(format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move { axum::serve(listener, app).await });
        let g = Glue::new(&GlueConfig { region: "us-east-1".into(), registry: "r".into(), access_key_id: Some("k".into()), secret_access_key: Some("s".into()), session_token: None, endpoint });
        assert_eq!(g.subjects().await.unwrap(), ["a", "b"]);
        assert_eq!(g.versions("a").await.unwrap(), [1, 2]);
        assert_eq!(g.delete_version("a", 1).await.unwrap_err().to_string(), "a checkpoint version");
    }

    #[test]
    fn numbers_named_by_records_are_forgotten_oldest_first_and_vouched_ones_kept() {
        let mut ids = Ids::default();
        let (kept, first) = (ids.number("kept", true), ids.number("first", false));
        for i in 0..MAX_FROM_RECORDS {
            ids.number(&format!("u{i}"), false);
        }
        assert_eq!((ids.number("kept", false), ids.uuid.contains_key(&first), ids.uuid.len()), (kept, false, MAX_FROM_RECORDS + 1));
        assert_ne!(ids.number("first", false), first);
    }

    #[test]
    fn dates_and_frames() {
        assert_eq!(amz_date(1_767_323_045), "20260102T030405Z");
        assert_eq!(amz_date(951_782_400), "20000229T000000Z");
        let uuid = "b7b4a7f0-9c96-4e4a-a687-fb5de9ef0c63";
        let framed = frame(uuid, b"hi").unwrap();
        assert_eq!((framed[0], framed[1], framed.len()), (3, 0, 20));
        let read = |b: &[u8]| split(b).and_then(|(uuid, p)| Some((uuid, p.bytes()?.into_owned())));
        assert_eq!(read(&framed), Some((uuid.to_string(), b"hi".to_vec())));
        // zlib of "hi"
        let mut z = framed[..18].to_vec();
        z[1] = 5;
        z.extend([0x78, 0x9c, 0xcb, 0xc8, 0x04, 0x00, 0x01, 0x3b, 0x00, 0xd2]);
        assert_eq!(read(&z), Some((uuid.to_string(), b"hi".to_vec())));
        assert_eq!(split(b"\0\0\0\0\x01rest-of-a-confluent-frame"), None);
        // A payload that inflates past the bound is not decoded at all, rather than cut.
        let mut bomb = flate2::write::ZlibEncoder::new(framed[..18].to_vec(), flate2::Compression::fast());
        std::io::Write::write_all(&mut bomb, &vec![0u8; MAX_INFLATED as usize + 1]).unwrap();
        let mut bomb = bomb.finish().unwrap();
        bomb[1] = 5;
        assert!(split(&bomb).is_some_and(|(_, p)| p.bytes().is_none()));
    }
}
