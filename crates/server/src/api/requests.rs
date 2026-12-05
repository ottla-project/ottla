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
use crate::state::Shared;

/// Requests kept, decided ones included; the oldest go first.
const KEEP: usize = 500;
const MAX_BODY: usize = 256 * 1024;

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

#[derive(Default)]
pub struct Store(Mutex<(u64, VecDeque<ChangeRequest>)>);

impl Store {
    fn lock(&self) -> std::sync::MutexGuard<'_, (u64, VecDeque<ChangeRequest>)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Requests outlive a configuration reload.
    pub fn adopt(&self, old: &Store) {
        *self.lock() = old.lock().clone();
    }

    fn add(&self, mut r: ChangeRequest) -> ChangeRequest {
        let mut s = self.lock();
        s.0 += 1;
        r.id = s.0;
        if s.1.len() == KEEP {
            s.1.pop_front();
        }
        s.1.push_back(r.clone());
        r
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

/// Ask for a change the caller may not make.
pub async fn create(State(shared): State<Shared>, a: Access, Json(b): Json<NewRequest>) -> R<ChangeRequest> {
    let method = b.method.to_uppercase();
    if !["POST", "PUT", "PATCH", "DELETE"].contains(&method.as_str()) {
        return Err(ApiError::bad_request("method must be POST, PUT, PATCH or DELETE"));
    }
    let cluster = cluster_of(&b.path).ok_or_else(|| ApiError::bad_request("path must start with /clusters/<name>/"))?;
    a.cluster(&cluster)?;
    if format!("/api{}", b.path).parse::<axum::http::Uri>().is_err() || b.body.as_ref().is_some_and(|v| v.to_string().len() > MAX_BODY) {
        return Err(ApiError::bad_request("the path is not a URL path, or the body is over 256 KiB"));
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
    Ok(Json(shared.get().requests.add(r)))
}

/// The caller's own requests and those for clusters the caller sees, newest first.
pub async fn list(State(shared): State<Shared>, a: Access) -> R<Vec<ChangeRequest>> {
    let all = shared.get().requests.lock().1.clone();
    Ok(Json(all.into_iter().rev().filter(|r| r.user == a.user || a.sees_cluster(&r.cluster)).collect()))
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
        if r.user == a.user { Err(ApiError::bad_request("someone else has to approve your request")) } else { Ok(()) }
    })?;
    a.audit("ChangeRequest", "approve", true);
    // The approver's credentials, nothing else of this request.
    let mut call = Request::builder().method(r.method.parse::<Method>().unwrap_or(Method::POST)).uri(format!("/api{}", r.path));
    for name in [header::COOKIE, header::AUTHORIZATION] {
        if let Some(v) = headers.get(&name) {
            call = call.header(name, v);
        }
    }
    for (name, v) in headers.iter().filter(|(n, _)| n.as_str().starts_with("x-")) {
        call = call.header(name, v);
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
    let state = shared.get();
    let mine = state.requests.lock().1.iter().any(|r| r.id == id && r.user == a.user);
    let r = state.requests.decide(id, if mine { Status::Withdrawn } else { Status::Rejected }, &a.user, note, |r| if mine { Ok(()) } else { a.cluster(&r.cluster).map(drop) })?;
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
        let id = s.add(request("amy")).id;
        assert_eq!(s.add(request("amy")).id, id + 1);
        assert!(s.decide(id, Status::Rejected, "bob", None, |_| Err(ApiError::forbidden())).is_err());
        assert_eq!(s.decide(id, Status::Rejected, "bob", Some("no".into()), |_| Ok(())).ok().map(|r| r.status), Some(Status::Rejected));
        assert!(s.decide(id, Status::Applying, "bob", None, |_| Ok(())).err().is_some_and(|e| e.message().contains("already rejected")));
        assert!(s.decide(99, Status::Applying, "bob", None, |_| Ok(())).is_err());
    }

    #[test]
    fn the_cluster_comes_from_the_path() {
        assert_eq!(cluster_of("/clusters/local/topics/a?x=1").as_deref(), Some("local"));
        assert_eq!(cluster_of("/clusters/my%20cluster/acls").as_deref(), Some("my cluster"));
        assert_eq!(cluster_of("/settings/config"), None);
        assert_eq!(cluster_of("/clusters/"), None);
    }
}
