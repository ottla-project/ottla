//! Change requests: someone who may not make a change asks for it, and someone who may makes it for them.
//! Approving replays the stored API call as the approver, so the approver's own permissions decide.

use std::collections::VecDeque;
use std::sync::Mutex;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Request, header};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tower::ServiceExt;

use super::R;
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::Resource;
use crate::state::Shared;

/// Requests kept, decided ones included; the oldest go first.
const KEEP: usize = 500;
const MAX_BODY: usize = 256 * 1024;
/// Characters of a reason or a note.
const MAX_TEXT: usize = 2000;
/// Undecided requests one user may have.
const MAX_PENDING: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Pending,
    /// Being replayed right now.
    Applying,
    Applied,
    /// Approved, but the call failed; `note` says why.
    Failed,
    Rejected,
    Withdrawn,
}

#[derive(Clone, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChangeRequest {
    id: u64,
    /// Epoch seconds.
    ts: u64,
    user: String,
    cluster: String,
    method: String,
    /// The API path, without `/api`.
    path: String,
    body: Option<Value>,
    reason: String,
    status: Status,
    decided_by: Option<String>,
    note: Option<String>,
}

pub struct Store(Mutex<(u64, VecDeque<ChangeRequest>)>);

/// Numbers start at the time: after a restart a number seen before it does not come to mean another request.
impl Default for Store {
    fn default() -> Self {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
        Self(Mutex::new((now, VecDeque::new())))
    }
}

impl Store {
    fn lock(&self) -> std::sync::MutexGuard<'_, (u64, VecDeque<ChangeRequest>)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Requests outlive a configuration reload.
    pub fn adopt(&self, old: &Store) {
        *self.lock() = old.lock().clone();
    }

    fn add(&self, mut r: ChangeRequest) -> Result<ChangeRequest, ApiError> {
        let mut s = self.lock();
        if s.1.iter().filter(|o| o.user == r.user && o.status == Status::Pending).count() >= MAX_PENDING {
            return Err(ApiError::bad_request(format!("you have {MAX_PENDING} requests waiting; withdraw one first")));
        }
        s.0 += 1;
        r.id = s.0;
        if s.1.len() >= KEEP {
            // A decided one goes before one that still waits.
            let oldest = s.1.iter().position(|o| !matches!(o.status, Status::Pending | Status::Applying)).unwrap_or(0);
            s.1.remove(oldest);
        }
        s.1.push_back(r.clone());
        Ok(r)
    }

    /// Moves a pending request to `to`, or says why it cannot be.
    fn decide(&self, id: u64, to: Status, by: &str, note: Option<String>, may: impl Fn(&ChangeRequest) -> Result<(), ApiError>) -> Result<ChangeRequest, ApiError> {
        let mut s = self.lock();
        let r = s.1.iter_mut().find(|r| r.id == id).ok_or_else(|| ApiError::not_found("request"))?;
        if r.status != Status::Pending {
            return Err(ApiError::bad_request(format!("the request is already {:?}", r.status).to_lowercase()));
        }
        may(r)?;
        (r.status, r.decided_by, r.note) = (to, Some(by.into()), note);
        Ok(r.clone())
    }

    fn finish(&self, id: u64, status: Status, note: Option<String>) {
        if let Some(r) = self.lock().1.iter_mut().find(|r| r.id == id) {
            (r.status, r.note) = (status, note);
            if status == Status::Pending {
                r.decided_by = None;
            }
        }
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct NewRequest {
    /// POST, PUT, PATCH or DELETE.
    method: String,
    /// A path under `/clusters/`, with its query string.
    path: String,
    body: Option<Value>,
    #[serde(default)]
    reason: String,
}

/// The cluster a path is about: `/clusters/<name>/...`.
fn cluster_of(path: &str) -> Option<String> {
    let name = path.strip_prefix("/clusters/")?.split(['/', '?']).next().filter(|n| !n.is_empty())?;
    let mut out = vec![];
    let mut bytes = name.bytes();
    while let Some(b) = bytes.next() {
        match b {
            b'%' => out.push(u8::from_str_radix(std::str::from_utf8(&[bytes.next()?, bytes.next()?]).ok()?, 16).ok()?),
            b => out.push(b),
        }
    }
    String::from_utf8(out).ok()
}

/// The kind of resource a path changes, by what follows the cluster.
fn kind(path: &str) -> Resource {
    match path.strip_prefix("/clusters/").and_then(|p| p.split(['/', '?']).nth(1)).unwrap_or("") {
        "topics" | "messages" | "log-dirs" | "reassignments" | "reassignment-plan" => Resource::Topic,
        "groups" => Resource::Consumer,
        s if s.starts_with("schema") => Resource::Schema,
        "connect" => Resource::Connector,
        "ksql" => Resource::Ksql,
        "acls" | "acl-sync" | "scram" => Resource::Acl,
        "quotas" => Resource::ClientQuota,
        _ => Resource::ClusterConfig,
    }
}

/// Whether the path escapes a character that needs none, which only serves to show a reviewer something else than what runs.
fn disguised(path: &str) -> bool {
    let plain = |hex: &[u8]| std::str::from_utf8(hex).ok().and_then(|h| u8::from_str_radix(h, 16).ok()).is_some_and(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b));
    path.as_bytes().windows(3).any(|w| w[0] == b'%' && plain(&w[1..]))
}

/// Who may read and decide a request: whoever may change that kind of resource in its cluster.
fn reviews(a: &Access, r: &ChangeRequest) -> bool {
    a.sees_cluster(&r.cluster) && a.changes(&r.cluster, kind(&r.path))
}

/// Ask for a change the caller may not make.
pub async fn create(State(shared): State<Shared>, a: Access, Json(b): Json<NewRequest>) -> R<ChangeRequest> {
    let method = b.method.to_uppercase();
    if !["POST", "PUT", "PATCH", "DELETE"].contains(&method.as_str()) {
        return Err(ApiError::bad_request("method must be POST, PUT, PATCH or DELETE"));
    }
    let cluster = cluster_of(&b.path).ok_or_else(|| ApiError::bad_request("path must start with /clusters/<name>/"))?;
    a.cluster(&cluster)?;
    // What is replayed is what the URL parser keeps: a path that loses something there (a #fragment) would
    // show the reviewer more than is run.
    let whole = format!("/api{}", b.path);
    let kept = whole.parse::<axum::http::Uri>().ok().is_some_and(|u| u.path_and_query().is_some_and(|p| p.as_str() == whole));
    if !kept || disguised(&b.path) || b.body.as_ref().is_some_and(|v| v.to_string().len() > MAX_BODY) {
        return Err(ApiError::bad_request("the path is not a plain URL path, or the body is over 256 KiB"));
    }
    if b.reason.chars().count() > MAX_TEXT {
        return Err(ApiError::bad_request(format!("the reason is over {MAX_TEXT} characters")));
    }
    a.audit("ChangeRequest", "create", true);
    let r = ChangeRequest {
        id: 0,
        ts: crate::auth::now(),
        user: a.user.clone(),
        cluster,
        method,
        path: b.path,
        body: b.body,
        reason: b.reason.trim().into(),
        status: Status::Pending,
        decided_by: None,
        note: None,
    };
    Ok(Json(shared.get().requests.add(r)?))
}

/// The caller's own requests and those the caller may decide, newest first.
pub async fn list(State(shared): State<Shared>, a: Access) -> R<Vec<ChangeRequest>> {
    let all = shared.get().requests.lock().1.clone();
    Ok(Json(all.into_iter().rev().filter(|r| r.user == a.user || reviews(&a, r)).collect()))
}

#[derive(Deserialize, Default, schemars::JsonSchema)]
pub struct Decision {
    /// Why, for the requester.
    note: Option<String>,
}

/// Makes the requested call as the approver. Nobody approves their own request.
pub async fn approve(State(shared): State<Shared>, a: Access, Path(id): Path<u64>, headers: HeaderMap) -> R<ChangeRequest> {
    let state = shared.get();
    let r = state.requests.decide(id, Status::Applying, &a.user, None, |r| {
        a.cluster(&r.cluster)?;
        if r.user == a.user {
            return Err(ApiError::bad_request("someone else has to approve your request"));
        }
        reviews(&a, r).then_some(()).ok_or_else(ApiError::forbidden)
    })?;
    a.audit("ChangeRequest", "approve", true);
    // The approver's credentials, nothing else of this request.
    let mut call = Request::builder().method(r.method.parse::<Method>().unwrap_or(Method::POST)).uri(format!("/api{}", r.path));
    for name in [header::COOKIE, header::AUTHORIZATION] {
        if let Some(v) = headers.get(&name) {
            call = call.header(name, v);
        }
    }
    // Behind a proxy the credentials are the headers it sets, whatever their names.
    if let crate::auth::Auth::Proxy(user, groups) = &state.auth {
        for name in std::iter::once(user).chain(groups) {
            for v in headers.get_all(name.as_str()) {
                call = call.header(name.as_str(), v);
            }
        }
    }
    let body = match &r.body {
        Some(v) => Body::from(v.to_string()),
        None => Body::empty(),
    };
    let outcome = match call.header(header::CONTENT_TYPE, "application/json").body(body) {
        Ok(call) => {
            let app = axum::Router::new().nest("/api", super::router()).with_state(shared.clone());
            let reply = app.oneshot(call).await.unwrap_or_else(|e| match e {});
            let status = reply.status();
            let text = axum::body::to_bytes(reply.into_body(), MAX_BODY).await.unwrap_or_default();
            // Refused for lack of permission: the request waits for someone who has it.
            if status == axum::http::StatusCode::FORBIDDEN {
                state.requests.finish(id, Status::Pending, None);
                return Err(ApiError::forbidden());
            }
            if status.is_success() { Ok(()) } else { Err(serde_json::from_slice::<Value>(&text).ok().and_then(|v| v["error"].as_str().map(str::to_string)).unwrap_or_else(|| status.to_string())) }
        }
        Err(e) => Err(e.to_string()),
    };
    let (status, note) = match outcome {
        Ok(()) => (Status::Applied, None),
        Err(why) => (Status::Failed, Some(why)),
    };
    state.requests.finish(id, status, note.clone());
    Ok(Json(ChangeRequest { status, note, ..r }))
}

/// Turns a request down; its author withdraws it the same way.
pub async fn reject(State(shared): State<Shared>, a: Access, Path(id): Path<u64>, d: Option<Json<Decision>>) -> R<ChangeRequest> {
    let note = d.and_then(|Json(d)| d.note).filter(|n| !n.trim().is_empty());
    if note.as_ref().is_some_and(|n| n.chars().count() > MAX_TEXT) {
        return Err(ApiError::bad_request(format!("the note is over {MAX_TEXT} characters")));
    }
    let state = shared.get();
    let mine = state.requests.lock().1.iter().any(|r| r.id == id && r.user == a.user);
    let r = state.requests.decide(id, if mine { Status::Withdrawn } else { Status::Rejected }, &a.user, note, |r| {
        if mine { Ok(()) } else { a.cluster(&r.cluster).and_then(|()| reviews(&a, r).then_some(()).ok_or_else(ApiError::forbidden)) }
    })?;
    a.audit("ChangeRequest", if mine { "withdraw" } else { "reject" }, true);
    Ok(Json(r))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(user: &str) -> ChangeRequest {
        ChangeRequest {
            id: 0,
            ts: 0,
            user: user.into(),
            cluster: "local".into(),
            method: "DELETE".into(),
            path: "/clusters/local/topics/a".into(),
            body: None,
            reason: String::new(),
            status: Status::Pending,
            decided_by: None,
            note: None,
        }
    }

    #[test]
    fn a_request_is_decided_once() {
        let s = Store::default();
        let id = s.add(request("amy")).unwrap().id;
        assert_eq!(s.add(request("amy")).unwrap().id, id + 1);
        assert!(s.decide(id, Status::Rejected, "bob", None, |_| Err(ApiError::forbidden())).is_err());
        assert_eq!(s.decide(id, Status::Rejected, "bob", Some("no".into()), |_| Ok(())).ok().map(|r| r.status), Some(Status::Rejected));
        assert!(s.decide(id, Status::Applying, "bob", None, |_| Ok(())).err().is_some_and(|e| e.message().contains("already rejected")));
        assert!(s.decide(99, Status::Applying, "bob", None, |_| Ok(())).is_err());
    }

    #[test]
    fn waiting_requests_are_capped_per_user_and_outlast_decided_ones() {
        let s = Store::default();
        let first = s.add(request("amy")).unwrap().id;
        for _ in 1..MAX_PENDING {
            s.add(request("amy")).unwrap();
        }
        assert!(s.add(request("amy")).is_err());
        s.decide(first + 1, Status::Rejected, "bob", None, |_| Ok(())).unwrap();
        for i in 0..=KEEP - MAX_PENDING {
            s.add(request(&format!("u{i}"))).unwrap();
        }
        let ids: Vec<u64> = s.lock().1.iter().map(|r| r.id).collect();
        assert!(ids.len() == KEEP && ids.contains(&first) && !ids.contains(&(first + 1)), "the decided one went first");
    }

    #[test]
    fn a_path_names_its_kind_and_hides_nothing() {
        assert_eq!(kind("/clusters/local/topics/a?x=1"), Resource::Topic);
        assert_eq!(kind("/clusters/local/acls"), Resource::Acl);
        assert_eq!(kind("/clusters/local/brokers/1/config"), Resource::ClusterConfig);
        assert!(disguised("/clusters/%70rod/topics/a") && !disguised("/clusters/my%20cluster/topics/a%2Fb"));
    }

    #[test]
    fn the_cluster_comes_from_the_path() {
        assert_eq!(cluster_of("/clusters/local/topics/a?x=1").as_deref(), Some("local"));
        assert_eq!(cluster_of("/clusters/my%20cluster/acls").as_deref(), Some("my cluster"));
        assert_eq!(cluster_of("/settings/config"), None);
        assert_eq!(cluster_of("/clusters/"), None);
    }
}
