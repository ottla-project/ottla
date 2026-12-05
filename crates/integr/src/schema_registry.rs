//! Confluent Schema Registry REST API (also served by Redpanda, Apicurio, Karapace).

use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::json;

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

pub struct SchemaRegistry(Http);

impl SchemaRegistry {
    pub fn new(endpoint: &Endpoint) -> Self {
        Self(Http::new(endpoint))
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.0.json(Method::GET, path, None, JSON).await
    }

    /// Of the default context, or of the named one (`.staging`).
    pub async fn subjects(&self, context: Option<&str>) -> Result<Vec<String>> {
        match context.filter(|c| !c.is_empty() && *c != ".") {
            Some(c) => self.get(&format!("/subjects?subjectPrefix={}", seg(&format!(":{c}:")))).await,
            None => self.get("/subjects").await,
        }
    }

    /// Context names, `.` being the default; just that one from registries without contexts.
    pub async fn contexts(&self) -> Vec<String> {
        // Apicurio's compatibility API writes the default context as `:.:`.
        let names: Vec<String> = self.get("/contexts").await.unwrap_or_else(|_| vec![".".into()]);
        names.into_iter().map(|n| if n == ":.:" { ".".into() } else { n }).collect()
    }

    pub async fn versions(&self, subject: &str) -> Result<Vec<i32>> {
        self.get(&format!("/subjects/{}/versions", seg(subject))).await
    }

    /// `version` is a number or `latest`.
    pub async fn version(&self, subject: &str, version: &str) -> Result<SchemaVersion> {
        self.get(&format!("/subjects/{}/versions/{}", seg(subject), seg(version))).await
    }

    pub async fn by_id(&self, id: u32) -> Result<NewSchema> {
        self.get(&format!("/schemas/ids/{id}")).await
    }

    /// Returns the schema id; registering an identical schema again returns the existing one.
    pub async fn register(&self, subject: &str, schema: &NewSchema) -> Result<u32> {
        #[derive(Deserialize, schemars::JsonSchema)]
        struct Id {
            id: u32,
        }
        let body = serde_json::to_value(schema).unwrap_or_default();
        Ok(self.0.json::<Id>(Method::POST, &format!("/subjects/{}/versions", seg(subject)), Some(&body), JSON).await?.id)
    }

    /// Against the subject's latest version; a subject with no versions is compatible with anything.
    pub async fn check(&self, subject: &str, schema: &NewSchema) -> Result<Compatibility> {
        let body = serde_json::to_value(schema).unwrap_or_default();
        let path = format!("/compatibility/subjects/{}/versions/latest?verbose=true", seg(subject));
        match self.0.json(Method::POST, &path, Some(&body), JSON).await {
            Err(crate::Error::Status { status: 404, .. }) => Ok(Compatibility { is_compatible: true, messages: vec![] }),
            r => r,
        }
    }

    pub async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<()> {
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
        self.0.text(Method::DELETE, &format!("/subjects/{}/versions/{version}", seg(subject)), None, JSON).await.map(drop)
    }

    /// The subject's level, or the global one it inherits; the global level for `None`.
    pub async fn compatibility(&self, subject: Option<&str>) -> Result<String> {
        #[derive(Deserialize, schemars::JsonSchema)]
        #[serde(rename_all = "camelCase")]
        struct Level {
            compatibility_level: String,
        }
        let path = subject.map_or("/config".to_string(), |s| format!("/config/{}?defaultToGlobal=true", seg(s)));
        Ok(self.get::<Level>(&path).await?.compatibility_level)
    }

    pub async fn set_compatibility(&self, subject: Option<&str>, level: &str) -> Result<()> {
        let path = subject.map_or("/config".to_string(), |s| format!("/config/{}", seg(s)));
        self.0.text(Method::PUT, &path, Some(&json!({ "compatibility": level })), JSON).await.map(drop)
    }
}
