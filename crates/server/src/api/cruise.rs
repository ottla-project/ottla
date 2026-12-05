//! Rebalancing through Cruise Control. Its answers are passed on as they are.

use axum::Json;
use axum::extract::{Path, State};
use ottla_integr::cruise::CruiseControl;
use serde::Deserialize;
use serde_json::Value;

use super::{R, S};
use crate::auth::Access;
use crate::error::ApiError;
use crate::rbac::{Action, Resource};
use crate::state::AppState;

fn client(s: &AppState, a: &Access, c: &str, action: Action) -> Result<CruiseControl, ApiError> {
    a.check(c, Resource::ClusterConfig, action, "")?;
    let endpoint = s.configs().find(|x| x.name == c).and_then(|x| x.cruise_control.clone());
    endpoint.map(|e| CruiseControl::new(&e)).ok_or_else(|| ApiError::not_found(format!("Cruise Control of cluster {c}")))
}

/// What Cruise Control is doing: monitor, executor, analyzer, anomaly detector.
pub async fn state(State(s): S, a: Access, Path(c): Path<String>) -> R<Value> {
    Ok(Json(client(&s, &a, &c, Action::View)?.state().await?))
}

/// Recent requests to Cruise Control and how far they are.
pub async fn tasks(State(s): S, a: Access, Path(c): Path<String>) -> R<Value> {
    Ok(Json(client(&s, &a, &c, Action::View)?.tasks().await?))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Rebalance {
    /// Only answer what would move. True unless said otherwise.
    dry_run: Option<bool>,
    /// Goals to balance for, in priority order; Cruise Control's defaults when empty.
    #[serde(default)]
    goals: Vec<String>,
}

/// The moves that would balance the cluster, and, unless it is a dry run, the order to make them.
pub async fn rebalance(State(s): S, a: Access, Path(c): Path<String>, Json(b): Json<Rebalance>) -> R<Value> {
    let dry_run = b.dry_run.unwrap_or(true);
    if b.goals.iter().any(|g| g.is_empty() || !g.bytes().all(|x| x.is_ascii_alphanumeric() || x == b'.')) {
        return Err(ApiError::bad_request("a goal is a class name such as DiskUsageDistributionGoal"));
    }
    Ok(Json(client(&s, &a, &c, if dry_run { Action::View } else { Action::Edit })?.rebalance(dry_run, &b.goals).await?))
}

/// Stops the moves in progress; finished ones stay.
pub async fn stop(State(s): S, a: Access, Path(c): Path<String>) -> R<Value> {
    Ok(Json(client(&s, &a, &c, Action::Edit)?.stop().await?))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, post};
    use ottla_integr::Endpoint;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn waits_for_a_computation_and_reports_errors() {
        let asked = Arc::new(AtomicUsize::new(0));
        let n = asked.clone();
        // Twice 202 with a task id, which the client must send back; then the result.
        let rebalance = move |headers: HeaderMap, axum::extract::RawQuery(q): axum::extract::RawQuery| {
            let n = n.clone();
            async move {
                let q = q.unwrap_or_default();
                assert!(q.contains("json=true") && q.contains("dryrun=true") && q.contains("goals=RackAwareGoal%2CDiskCapacityGoal"), "{q}");
                match n.fetch_add(1, Ordering::SeqCst) {
                    0 => (StatusCode::ACCEPTED, [("User-Task-ID", "t-1")], Json(json!({ "progress": [] }))),
                    k => {
                        assert_eq!(headers.get("User-Task-ID").and_then(|v| v.to_str().ok()), Some("t-1"));
                        if k == 1 {
                            (StatusCode::ACCEPTED, [("User-Task-ID", "t-1")], Json(json!({ "progress": [] })))
                        } else {
                            (StatusCode::OK, [("User-Task-ID", "t-1")], Json(json!({ "summary": { "numReplicaMovements": 4 } })))
                        }
                    }
                }
            }
        };
        let app = axum::Router::new()
            .route("/kafkacruisecontrol/rebalance", post(rebalance))
            .route("/kafkacruisecontrol/state", get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "errorMessage": "not enough valid windows" }))) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let cc = CruiseControl::new(&Endpoint { url, username: None, password: None }).impatient();
        let plan = cc.rebalance(true, &["RackAwareGoal".into(), "DiskCapacityGoal".into()]).await.unwrap();
        assert_eq!((plan["summary"]["numReplicaMovements"].as_i64(), asked.load(Ordering::SeqCst)), (Some(4), 3));
        assert_eq!(cc.state().await.unwrap_err().to_string(), "not enough valid windows");
    }
}
