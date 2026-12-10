use axum::Json;
use axum::extract::{Path, Query, State};
use futures_util::future::try_join_all;
use ottla_integr::schema_registry::{Compatibility, NewSchema, SchemaVersion};
use serde::{Deserialize, Serialize};

use super::{ListQuery, Page, R, S, Verdict};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};

type Done = Result<(), ApiError>;

/// Subjects by name, each with its latest version; only the requested page is fetched.
#[derive(Deserialize, schemars::JsonSchema)]
pub struct InContext {
    /// A context name such as `.staging`; the default context when absent.
    context: Option<String>,
}

pub async fn contexts(State(s): S, a: Access, Path(c): Path<String>) -> R<Vec<String>> {
    a.cluster(&c)?;
    Ok(Json(s.registry(&c)?.client.contexts().await))
}

pub async fn list(State(s): S, a: Access, Path(c): Path<String>, Query(q): Query<ListQuery>, Query(x): Query<InContext>) -> R<Page<SchemaVersion>> {
    a.cluster(&c)?;
    let r = s.registry(&c)?;
    let needle = q.q.to_lowercase();
    let mut subjects = r.client.subjects(x.context.as_deref()).await?;
    subjects.retain(|n| n.to_lowercase().contains(&needle) && a.allowed(&c, Resource::Schema, Action::View, n));
    subjects.sort();
    let total = subjects.len();
    let size = q.size.unwrap_or(50).clamp(1, 500);
    let page = subjects.into_iter().skip(q.page.saturating_mul(size)).take(size);
    let latest = async |subject: String| r.client.version(&subject, "latest").await;
    let items = try_join_all(page.map(latest)).await?;
    Ok(Json(Page { total, items }))
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "SchemaDetail")]
pub struct Detail {
    subject: String,
    compatibility: String,
    /// Oldest first.
    versions: Vec<SchemaVersion>,
}

pub async fn detail(State(s): S, a: Access, Path((c, subject)): Path<(String, String)>) -> R<Detail> {
    a.check(&c, Resource::Schema, Action::View, &subject)?;
    let r = s.registry(&c)?;
    let numbers = r.client.versions(&subject).await?;
    let (versions, compatibility) = tokio::try_join!(try_join_all(numbers.iter().map(async |v| r.client.version(&subject, &v.to_string()).await)), r.client.compatibility(Some(&subject)))?;
    Ok(Json(Detail { subject, compatibility, versions }))
}

#[derive(Serialize, schemars::JsonSchema)]
pub struct Registered {
    id: u32,
}

/// A schema's references are fetched for it, so the caller has to be able to see each.
fn refers(a: &Access, c: &str, schema: &NewSchema) -> Result<(), ApiError> {
    schema.references.iter().try_for_each(|r| a.check(c, Resource::Schema, Action::View, &r.subject))
}

/// A new subject, or a new version of an existing one.
pub async fn register(State(s): S, a: Access, Path((c, subject)): Path<(String, String)>, Json(schema): Json<NewSchema>) -> R<Registered> {
    a.check(&c, Resource::Schema, Action::Edit, &subject)?;
    refers(&a, &c, &schema)?;
    Ok(Json(Registered { id: s.registry(&c)?.client.register(&subject, &schema).await? }))
}

pub async fn check(State(s): S, a: Access, Path((c, subject)): Path<(String, String)>, Json(schema): Json<NewSchema>) -> R<Compatibility> {
    a.check(&c, Resource::Schema, Action::View, &subject)?;
    refers(&a, &c, &schema)?;
    Ok(Json(s.registry(&c)?.client.check(&subject, &schema).await?))
}

/// Whether the server's own parser takes the schema, which is what reading with it needs.
pub async fn parse(State(s): S, a: Access, Path(c): Path<String>, Json(schema): Json<NewSchema>) -> R<Verdict> {
    a.cluster(&c)?;
    refers(&a, &c, &schema)?;
    let parsed = s.registry(&c)?.parse(&schema, &|subject| a.allowed(&c, Resource::Schema, Action::View, subject)).await;
    Ok(Json(Verdict { error: parsed.map_or_else(Some, |p| p.problem().map(str::to_string)) }))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[schemars(rename = "CompatibilityLevel")]
pub struct Level {
    level: String,
}

pub async fn set_compatibility(State(s): S, a: Access, Path((c, subject)): Path<(String, String)>, Json(l): Json<Level>) -> Done {
    a.check(&c, Resource::Schema, Action::Edit, &subject)?;
    Ok(s.registry(&c)?.client.set_compatibility(Some(&subject), &l.level).await?)
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Delete {
    /// Also drops the soft-deleted versions, freeing the subject name's history.
    #[serde(default)]
    permanent: bool,
}

pub async fn delete(State(s): S, a: Access, Path((c, subject)): Path<(String, String)>, Query(d): Query<Delete>) -> Done {
    a.check(&c, Resource::Schema, Action::Delete, &subject)?;
    Ok(s.registry(&c)?.client.delete_subject(&subject, d.permanent).await?)
}

pub async fn delete_version(State(s): S, a: Access, Path((c, subject, version)): Path<(String, String, i32)>) -> Done {
    a.check(&c, Resource::Schema, Action::Delete, &subject)?;
    Ok(s.registry(&c)?.client.delete_version(&subject, version).await?)
}

pub async fn global_compatibility(State(s): S, a: Access, Path(c): Path<String>) -> R<String> {
    a.cluster(&c)?;
    Ok(Json(s.registry(&c)?.client.compatibility(None).await?))
}

pub async fn set_global_compatibility(State(s): S, a: Access, Path(c): Path<String>, Json(l): Json<Level>) -> Done {
    a.check(&c, Resource::Schema, Action::Edit, "")?;
    Ok(s.registry(&c)?.client.set_compatibility(None, &l.level).await?)
}
