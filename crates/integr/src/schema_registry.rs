//! Confluent Schema Registry REST API (also served by Redpanda, Apicurio, Karapace).

use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::glue::{Glue, GlueConfig};
use crate::http::{Http, seg};
use crate::{Endpoint, Result};

const JSON: &str = "application/vnd.schemaregistry.v1+json";

fn avro() -> String {
    "AVRO".into()
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Reference {
    /// The name the schema imports it by.
    pub name: String,
    pub subject: String,
    pub version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SchemaVersion {
    pub subject: String,
    pub version: i32,
    pub id: u32,
    /// The registry leaves it out for Avro.
    #[serde(default = "avro")]
    pub schema_type: String,
    pub schema: String,
    #[serde(default)]
    pub references: Vec<Reference>,
    /// AWS Glue's id of the version; `id` is then only a number ottla gave it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct NewSchema {
    #[serde(default = "avro")]
    pub schema_type: String,
    pub schema: String,
    #[serde(default)]
    pub references: Vec<Reference>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Compatibility {
    pub is_compatible: bool,
    #[serde(default)]
    pub messages: Vec<String>,
}

/// `schema_registry = { url, context }`.
#[derive(Debug, Clone, Deserialize)]
pub struct RegistryConfig {
    #[serde(flatten)]
    pub endpoint: Endpoint,
    /// The context record ids are looked up in (`.staging`); the default one when absent.
    pub context: Option<String>,
}

/// A context name ottla can put in a qualified subject: `.` and a name without `:`.
pub fn valid_context(c: &str) -> bool {
    c.starts_with('.') && !c.contains(':')
}

pub struct SchemaRegistry(Http, Option<Glue>, Option<String>);

impl SchemaRegistry {
    pub fn new(endpoint: &Endpoint) -> Self {
        Self(Http::new(endpoint), None, None)
    }

    pub fn from_config(cfg: &RegistryConfig) -> Self {
        let context = cfg.context.clone().filter(|c| c != ".");
        Self(Http::new(&cfg.endpoint), None, context)
    }

    /// `subject` qualified with the configured context; as it is when it names one already.
    pub fn qualify(&self, subject: &str) -> String {
        match &self.2 {
            Some(c) if !subject.starts_with(':') => format!(":{c}:{subject}"),
            _ => subject.to_string(),
        }
    }

    /// Asks an id-only API in the configured context.
    fn in_context(&self, path: String) -> String {
        match &self.2 {
            Some(c) => format!("{path}?subject={}", seg(&format!(":{c}:"))),
            None => path,
        }
    }

    pub fn glue(cfg: &GlueConfig) -> Self {
        Self(Http::new(&Endpoint { url: String::new(), username: None, password: None }), Some(Glue::new(cfg)), None)
    }

    /// The Glue registry behind this, when it is one: its messages are framed differently.
    pub fn as_glue(&self) -> Option<&Glue> {
        self.1.as_ref()
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.0.json(Method::GET, path, None, JSON).await
    }

    /// Of the default context, or of the named one (`.staging`).
    pub async fn subjects(&self, context: Option<&str>) -> Result<Vec<String>> {
        if let Some(g) = &self.1 {
            return g.subjects().await;
        }
        match context.filter(|c| !c.is_empty() && *c != ".") {
            Some(c) => self.get(&format!("/subjects?subjectPrefix={}", seg(&format!(":{c}:")))).await,
            None => self.get("/subjects").await,
        }
    }

    /// Context names, `.` being the default; just that one from registries without contexts.
    pub async fn contexts(&self) -> Vec<String> {
        if self.1.is_some() {
            return vec![".".into()];
        }
        // Apicurio's compatibility API writes the default context as `:.:`.
        let names: Vec<String> = self.get("/contexts").await.unwrap_or_else(|_| vec![".".into()]);
        names.into_iter().map(|n| if n == ":.:" { ".".into() } else { n }).collect()
    }

    pub async fn versions(&self, subject: &str) -> Result<Vec<i32>> {
        if let Some(g) = &self.1 {
            return g.versions(subject).await;
        }
        self.get(&format!("/subjects/{}/versions", seg(subject))).await
    }

    /// `version` is a number or `latest`.
    pub async fn version(&self, subject: &str, version: &str) -> Result<SchemaVersion> {
        if let Some(g) = &self.1 {
            return g.version(subject, version).await;
        }
        self.get(&format!("/subjects/{}/versions/{}", seg(subject), seg(version))).await
    }

    pub async fn by_id(&self, id: u32) -> Result<NewSchema> {
        if let Some(g) = &self.1 {
            return g.by_id(id).await;
        }
        self.get(&self.in_context(format!("/schemas/ids/{id}"))).await
    }

    /// The subjects a schema id is registered under.
    pub async fn subjects_of(&self, id: u32) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Of {
            subject: String,
        }
        let of: Vec<Of> = self.get(&self.in_context(format!("/schemas/ids/{id}/versions"))).await?;
        Ok(of.into_iter().map(|o| o.subject).collect())
    }

    /// Returns the schema id; registering an identical schema again returns the existing one.
    pub async fn register(&self, subject: &str, schema: &NewSchema) -> Result<u32> {
        if let Some(g) = &self.1 {
            return g.register(subject, schema).await;
        }
        #[derive(Deserialize, schemars::JsonSchema)]
        struct Id {
            id: u32,
        }
        let body = serde_json::to_value(schema).unwrap_or_default();
        Ok(self.0.json::<Id>(Method::POST, &format!("/subjects/{}/versions", seg(subject)), Some(&body), JSON).await?.id)
    }

    /// Against the subject's latest version; a subject with no versions is compatible with anything.
    pub async fn check(&self, subject: &str, schema: &NewSchema) -> Result<Compatibility> {
        if let Some(g) = &self.1 {
            return g.check(schema).await;
        }
        let body = serde_json::to_value(schema).unwrap_or_default();
        let path = format!("/compatibility/subjects/{}/versions/latest?verbose=true", seg(subject));
        match self.0.json(Method::POST, &path, Some(&body), JSON).await {
            Err(crate::Error::Status { status: 404, .. }) => Ok(Compatibility { is_compatible: true, messages: vec![] }),
            r => r,
        }
    }

    pub async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<()> {
        if let Some(g) = &self.1 {
            return g.delete_subject(subject).await;
        }
        let path = format!("/subjects/{}", seg(subject));
        // A subject that is already soft-deleted answers 404 here and can still be deleted for good.
        match self.0.text(Method::DELETE, &path, None, JSON).await {
            Err(crate::Error::Status { status: 404, .. }) if permanent => {}
            r => drop(r?),
        }
        if permanent {
            self.0.text(Method::DELETE, &format!("{path}?permanent=true"), None, JSON).await?;
        }
        Ok(())
    }

    pub async fn delete_version(&self, subject: &str, version: i32) -> Result<()> {
        if let Some(g) = &self.1 {
            return g.delete_version(subject, version).await;
        }
        self.0.text(Method::DELETE, &format!("/subjects/{}/versions/{version}", seg(subject)), None, JSON).await.map(drop)
    }

    /// The subject's level, or the global one it inherits; the global level for `None`.
    pub async fn compatibility(&self, subject: Option<&str>) -> Result<String> {
        if let Some(g) = &self.1 {
            // Glue has no registry-wide level.
            return match subject {
                Some(s) => g.compatibility(s).await,
                None => Ok(String::new()),
            };
        }
        #[derive(Deserialize, schemars::JsonSchema)]
        #[serde(rename_all = "camelCase")]
        struct Level {
            compatibility_level: String,
        }
        let path = subject.map_or("/config".to_string(), |s| format!("/config/{}?defaultToGlobal=true", seg(s)));
        Ok(self.get::<Level>(&path).await?.compatibility_level)
    }

    pub async fn set_compatibility(&self, subject: Option<&str>, level: &str) -> Result<()> {
        if let Some(g) = &self.1 {
            return match subject {
                Some(s) => g.set_compatibility(s, level).await,
                None => Err(crate::Error::Status { status: 400, message: "Glue sets compatibility per schema".into() }),
            };
        }
        let path = subject.map_or("/config".to_string(), |s| format!("/config/{}", seg(s)));
        self.0.text(Method::PUT, &path, Some(&json!({ "compatibility": level })), JSON).await.map(drop)
    }
}
