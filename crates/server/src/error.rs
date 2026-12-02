use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

pub struct ApiError(StatusCode, String);

impl ApiError {
    pub fn not_found(what: impl Into<String>) -> Self {
        Self(StatusCode::NOT_FOUND, format!("{} not found", what.into()))
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, msg.into())
    }

    pub fn unauthorized() -> Self {
        Self(StatusCode::UNAUTHORIZED, "sign in required".into())
    }

    pub fn forbidden() -> Self {
        Self(StatusCode::FORBIDDEN, "not permitted".into())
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

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "error": self.1 }))).into_response()
    }
}
