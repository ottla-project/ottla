//! A cluster's Schema Registry, with the parsed schemas message reads decode with.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use ottla_integr::schema_registry::{NewSchema, Reference, SchemaRegistry};
use ottla_kafka::model::Decoder;
use ottla_serde::registry::{self, Parsed};

pub struct Registry {
    pub client: SchemaRegistry,
    /// Schema ids are immutable, so entries never go stale. Failures are kept too: a bad id stays bad.
    parsed: Mutex<HashMap<u32, Option<Arc<Parsed>>>>,
}

/// References nest; this bounds a cycle.
const MAX_REFERENCES: usize = 200;

impl Registry {
    pub fn new(client: SchemaRegistry) -> Self {
        Self { client, parsed: Mutex::default() }
    }

    fn cached(&self, id: u32) -> Option<Option<Arc<Parsed>>> {
        self.parsed.lock().unwrap_or_else(|e| e.into_inner()).get(&id).cloned()
    }

    /// Compiles a schema the way a read would, its references fetched from the registry.
    pub async fn parse(&self, schema: &NewSchema) -> Result<Parsed, String> {
        // Dependencies first, each once.
        let mut resolved: Vec<registry::Reference> = vec![];
        let mut pending: Vec<Reference> = schema.references.clone();
        while let Some(r) = pending.pop() {
            if resolved.iter().any(|x| x.name == r.name) {
                continue;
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
        let fetch = async { self.parse(&self.client.by_id(id).await.map_err(|e| e.to_string())?).await };
        let parsed = match fetch.await {
            Ok(p) => Some(Arc::new(p)),
            Err(e) => {
                tracing::warn!(id, "schema not usable: {e}");
                None
            }
        };
        self.parsed.lock().unwrap_or_else(|e| e.into_inner()).insert(id, parsed.clone());
        parsed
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
        let latest = self.client.version(subject, "latest").await.map_err(|e| format!("subject {subject}: {e}"))?;
        let payload = self.parsed(latest.id).await.ok_or_else(|| format!("schema {} of {subject} is not usable", latest.id))?.encode(json)?;
        match &latest.uuid {
            Some(uuid) => ottla_integr::glue::frame(uuid, &payload).ok_or_else(|| format!("schema version id {uuid} is not a UUID")),
            None => Ok(registry::frame(latest.id, &payload)),
        }
    }

    /// Decodes registry-framed bytes. A schema seen for the first time is fetched in place,
    /// blocking this worker thread for the round trip; after that it is a map lookup.
    pub fn decoder(self: &Arc<Self>) -> Decoder {
        let this = self.clone();
        Arc::new(move |b: &[u8], _key: Option<&[u8]>| {
            let (id, payload) = match this.client.as_glue() {
                Some(g) => {
                    let (uuid, payload) = ottla_integr::glue::split(b)?;
                    (g.number(&uuid), std::borrow::Cow::Owned(payload))
                }
                None => {
                    let (id, payload) = registry::split(b)?;
                    (id, std::borrow::Cow::Borrowed(payload))
                }
            };
            let parsed = match this.cached(id) {
                Some(p) => p,
                None => tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(this.load(id))),
            };
            parsed?.decode(&payload)
        })
    }
}
