//! A cluster's Schema Registry, with the parsed schemas message reads decode with.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ottla_integr::schema_registry::{NewSchema, Reference, SchemaRegistry};
use ottla_kafka::model::Decoder;
use ottla_serde::registry::{self, Parsed};

pub struct Registry {
    pub client: SchemaRegistry,
    /// Schema ids are immutable, so a parsed schema never goes stale. A failure is kept for [`RETRY`] only:
    /// the id may be registered a moment later, or the registry may have been down. Ids come from record
    /// bytes, so the map is bounded.
    parsed: Mutex<HashMap<u32, Cached>>,
    /// Set when the registry did not answer in time: until then an unknown id is not asked about, since a
    /// read waits on each one and records can name any number of them.
    slow: Mutex<Option<Instant>>,
    /// The subjects each id is under, for readers who may not view every schema; asked again after [`RETRY`].
    subjects: Mutex<HashMap<u32, Under>>,
}

/// The subjects of an id, and when they were asked for.
type Under = (Arc<Vec<String>>, Instant);

/// Whether the reader may view a subject.
pub type May = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// How long one schema may take to fetch, and how long the registry is left alone after it took longer.
const LOAD: Duration = Duration::from_secs(5);
const BACK_OFF: Duration = Duration::from_secs(30);

/// A schema, or that it could not be had, and when that was found out.
type Cached = (Option<Arc<Parsed>>, Instant);

const RETRY: Duration = Duration::from_secs(60);
const MAX_CACHED: usize = 10_000;

/// References nest; this bounds a cycle.
const MAX_REFERENCES: usize = 200;

impl Registry {
    pub fn new(client: SchemaRegistry) -> Self {
        Self { client, parsed: Mutex::default(), slow: Mutex::default(), subjects: Mutex::default() }
    }

    fn cached(&self, id: u32) -> Option<Option<Arc<Parsed>>> {
        let parsed = self.parsed.lock().unwrap_or_else(|e| e.into_inner());
        parsed.get(&id).filter(|(p, at)| p.is_some() || at.elapsed() < RETRY).map(|(p, _)| p.clone())
    }

    fn remember(&self, id: u32, parsed: Option<Arc<Parsed>>) {
        let mut all = self.parsed.lock().unwrap_or_else(|e| e.into_inner());
        // Failures go first, the stale ones and then all of them: ids that records made up must not keep a real schema out.
        if all.len() >= MAX_CACHED {
            all.retain(|_, (p, at)| p.is_some() || at.elapsed() < RETRY);
        }
        if all.len() >= MAX_CACHED {
            all.retain(|_, (p, _)| p.is_some());
        }
        if all.len() >= MAX_CACHED && !all.contains_key(&id) {
            let any = all.keys().next().copied();
            any.map(|k| all.remove(&k));
        }
        all.insert(id, (parsed, Instant::now()));
    }

    /// Compiles a schema the way a read would, its references fetched from the registry.
    /// `may`: whether the caller may see a subject; a reference of a reference is fetched like the first.
    pub async fn parse(&self, schema: &NewSchema, may: &(dyn Fn(&str) -> bool + Sync)) -> Result<Parsed, String> {
        // Dependencies first, each once. The schema's own references are taken before those of its
        // references, so a name means what the schema says it means.
        let mut resolved: Vec<registry::Reference> = vec![];
        let mut pending: std::collections::VecDeque<Reference> = schema.references.clone().into();
        while let Some(r) = pending.pop_front() {
            if resolved.iter().any(|x| x.name == r.name) {
                continue;
            }
            if !may(&r.subject) {
                return Err(format!("the reference {:?} is to a subject you may not view", r.name));
            }
            if resolved.len() >= MAX_REFERENCES {
                return Err("too many schema references".to_string());
            }
            let v = self.client.version(&r.subject, &r.version.to_string()).await.map_err(|e| e.to_string())?;
            pending.extend(v.references);
            resolved.insert(0, registry::Reference { name: r.name, schema: v.schema });
        }
        Parsed::new(&schema.schema_type, &schema.schema, resolved)
    }

    async fn load(&self, id: u32) -> Option<Arc<Parsed>> {
        if self.slow.lock().unwrap_or_else(|e| e.into_inner()).is_some_and(|until| until > Instant::now()) {
            return None;
        }
        let fetch = async { self.parse(&self.client.by_id(id).await.map_err(|e| e.to_string())?, &|_| true).await };
        let parsed = match tokio::time::timeout(LOAD, fetch).await {
            Err(_) => {
                tracing::warn!(id, "the schema registry did not answer in {LOAD:?}; unknown schemas are not asked for during the next {BACK_OFF:?}");
                *self.slow.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now() + BACK_OFF);
                return None;
            }
            Ok(Ok(p)) => Some(Arc::new(p)),
            Ok(Err(e)) => {
                tracing::warn!(id, "schema not usable: {e}");
                None
            }
        };
        self.remember(id, parsed.clone());
        parsed
    }

    /// The subjects the id is under; none when the registry does not say.
    async fn subjects_of(&self, id: u32) -> Arc<Vec<String>> {
        let fresh = |(s, at): &Under| (at.elapsed() < RETRY).then(|| s.clone());
        if let Some(s) = self.subjects.lock().unwrap_or_else(|e| e.into_inner()).get(&id).and_then(fresh) {
            return s;
        }
        if self.slow.lock().unwrap_or_else(|e| e.into_inner()).is_some_and(|until| until > Instant::now()) {
            return Arc::default();
        }
        let found = match tokio::time::timeout(LOAD, self.client.subjects_of(id)).await {
            Err(_) => {
                *self.slow.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now() + BACK_OFF);
                return Arc::default();
            }
            Ok(s) => Arc::new(s.unwrap_or_default()),
        };
        let mut all = self.subjects.lock().unwrap_or_else(|e| e.into_inner());
        if all.len() >= MAX_CACHED {
            all.clear();
        }
        all.insert(id, (found.clone(), Instant::now()));
        found
    }

    /// The parsed schema with this id; `None` when it cannot be fetched or parsed.
    pub async fn parsed(&self, id: u32) -> Option<Arc<Parsed>> {
        match self.cached(id) {
            Some(p) => p,
            None => self.load(id).await,
        }
    }

    /// Frames JSON text in the latest schema of `subject`.
    pub async fn encode(&self, subject: &str, json: &str) -> Result<Vec<u8>, String> {
        let subject = &self.client.qualify(subject);
        let latest = self.client.version(subject, "latest").await.map_err(|e| format!("subject {subject}: {e}"))?;
        let payload = self.parsed(latest.id).await.ok_or_else(|| format!("schema {} of {subject} is not usable", latest.id))?.encode(json)?;
        match &latest.uuid {
            Some(uuid) => ottla_integr::glue::frame(uuid, &payload).ok_or_else(|| format!("schema version id {uuid} is not a UUID")),
            None => Ok(registry::frame(latest.id, &payload)),
        }
    }

    /// Decodes registry-framed bytes. A schema seen for the first time is fetched in place,
    /// blocking this worker thread for the round trip; after that it is a map lookup.
    /// `may`: for a reader who may not view every schema. A record names its schema by a number anyone can
    /// write, and decoding shows the schema's fields, so it is decoded only with a schema of a subject the
    /// reader may view. Glue names schemas by UUIDs that cannot be guessed, and is not asked.
    pub fn decoder(self: &Arc<Self>, may: Option<May>) -> Decoder {
        let this = self.clone();
        Arc::new(move |b: &[u8], _key: Option<&[u8]>| {
            let (id, glue) = match this.client.as_glue() {
                Some(g) => (g.number(&ottla_integr::glue::split(b)?.0), true),
                None => (registry::split(b)?.0, false),
            };
            if let Some(may) = may.as_ref().filter(|_| !glue) {
                let subjects = tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(this.subjects_of(id)));
                subjects.iter().any(|s| may(s)).then_some(())?;
            }
            let parsed = match this.cached(id) {
                Some(p) => p,
                None => tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(this.load(id))),
            };
            // Only a record whose schema is known is inflated.
            let parsed = parsed?;
            match glue {
                true => parsed.decode(&ottla_integr::glue::split(b)?.1.bytes()?),
                false => parsed.decode(registry::split(b)?.1),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::get};
    use serde_json::json;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_schema_decodes_only_for_who_may_view_one_of_its_subjects() {
        let schema = r#"{"type":"record","name":"Pay","fields":[{"name":"salary","type":"long"}]}"#;
        let app = Router::new()
            .route("/schemas/ids/7", get(move || async move { Json(json!({"schema": schema})) }))
            .route("/schemas/ids/7/versions", get(|| async { Json(json!([{"subject": "hr-value", "version": 1}])) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let registry = Arc::new(Registry::new(SchemaRegistry::new(&ottla_integr::Endpoint { url, username: None, password: None })));
        // Schema 7, salary 0: bytes anyone who may produce can write.
        let record = [0, 0, 0, 0, 7, 0];
        let as_who = |subject: &'static str| registry.decoder(Some(Arc::new(move |s: &str| s == subject)))(&record, None);
        assert_eq!(as_who("orders-value"), None);
        assert_eq!(as_who("hr-value").as_deref(), Some(r#"{"salary":0}"#));
        assert_eq!(registry.decoder(None)(&record, None).as_deref(), Some(r#"{"salary":0}"#));
        // An id the registry does not place is nobody's.
        assert_eq!(registry.decoder(Some(Arc::new(|_: &str| true)))(&[0, 0, 0, 0, 9, 0], None), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ids_are_looked_up_in_the_configured_context() {
        use axum::extract::Query;
        use std::collections::HashMap;
        type Q = Query<HashMap<String, String>>;
        let staging = r#"{"type":"record","name":"S","fields":[{"name":"n","type":"long"}]}"#;
        let default = r#"{"type":"record","name":"D","fields":[{"name":"m","type":"long"}]}"#;
        let pick = move |q: Q| async move { Json(json!({"schema": if q.get("subject").map(String::as_str) == Some(":.staging:") { staging } else { default }})) };
        let subjects = |q: Q| async move { Json(json!([{"subject": format!("{}orders-value", q.get("subject").cloned().unwrap_or_default()), "version": 1}])) };
        let app = Router::new().route("/schemas/ids/7", get(pick)).route("/schemas/ids/7/versions", get(subjects));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let cfg = ottla_integr::schema_registry::RegistryConfig { endpoint: ottla_integr::Endpoint { url, username: None, password: None }, context: Some(".staging".into()) };
        let registry = Arc::new(Registry::new(SchemaRegistry::from_config(&cfg)));
        let as_who = |subject: &'static str| registry.decoder(Some(Arc::new(move |s: &str| s == subject)))(&[0, 0, 0, 0, 7, 0], None);
        assert_eq!(as_who("orders-value"), None, "the subject of the id is the qualified one");
        assert_eq!(as_who(":.staging:orders-value").as_deref(), Some(r#"{"n":0}"#));
        assert_eq!(registry.client.qualify("orders-value"), ":.staging:orders-value");
        assert_eq!(registry.client.qualify(":.prod:orders-value"), ":.prod:orders-value");
    }
}
