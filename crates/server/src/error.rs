use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

#[derive(Debug)]
pub struct ApiError(StatusCode, String);

impl ApiError {
    pub fn not_found(what: impl Into<String>) -> Self {
        Self(StatusCode::NOT_FOUND, format!("{} not found", what.into()))
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, msg.into())
    }

    pub fn bad_gateway(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_GATEWAY, msg.into())
    }

    pub fn busy(msg: impl Into<String>) -> Self {
        Self(StatusCode::TOO_MANY_REQUESTS, msg.into())
    }

    pub fn unauthorized() -> Self {
        Self(StatusCode::UNAUTHORIZED, "sign in required".into())
    }

    pub fn read_only(cluster: &str) -> Self {
        Self(StatusCode::FORBIDDEN, format!("cluster {cluster} is read-only"))
    }

    /// Refused for a reason worth telling.
    pub fn denied(msg: impl Into<String>) -> Self {
        Self(StatusCode::FORBIDDEN, msg.into())
    }

    pub fn forbidden() -> Self {
        Self(StatusCode::FORBIDDEN, "not permitted".into())
    }
}

impl ApiError {
    pub fn message(&self) -> &str {
        &self.1
    }
}

impl From<ottla_kafka::Error> for ApiError {
    fn from(e: ottla_kafka::Error) -> Self {
        let status = match e {
            ottla_kafka::Error::NotFound(_) => StatusCode::NOT_FOUND,
            ottla_kafka::Error::Invalid(_) => StatusCode::BAD_REQUEST,
            ottla_kafka::Error::Kafka(_) => StatusCode::BAD_GATEWAY,
        };
        Self(status, e.to_string())
    }
}

impl From<ottla_integr::Error> for ApiError {
    fn from(e: ottla_integr::Error) -> Self {
        let status = match &e {
            // The service's own verdict on the request passes through; anything else is its failure.
            ottla_integr::Error::Status { status, .. } if (400..500).contains(status) => StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_REQUEST),
            _ => StatusCode::BAD_GATEWAY,
        };
        // 401 and 403 here are about ottla's own credentials for the service, not the caller's session.
        let status = if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) { StatusCode::BAD_GATEWAY } else { status };
        Self(status, e.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "error": self.1 }))).into_response()
    }
}
