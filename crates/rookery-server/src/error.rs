//! Structured API errors and custom Axum extractors.
//!
//! Every non-2xx API response uses [`rookery_core::api::ApiError`] with a
//! redacted message and the HTTP status defined by [`ErrorCode::http_status`].
//! JSON deserialization failures map to `400 bad_request`, never Axum's 422
//! (see `docs/contracts/worker-api.md`).

use axum::{
    extract::{
        rejection::{JsonRejection, PathRejection, QueryRejection},
        FromRequest, FromRequestParts, Path, Query, Request,
    },
    http::{request::Parts, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use rookery_core::{
    api::{ApiError, ErrorCode},
    config::ConfigError,
    error::{Error as CoreError, InvalidTransition},
    policy::DenyReason,
    redact::redact,
    traits::{adapter::AdapterError, runtime::RuntimeError, store::StoreError},
};
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Unified server error that renders directly into a JSON [`ApiError`].
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct ServerError {
    pub code: ErrorCode,
    pub message: String,
    pub details: Option<Value>,
}

impl ServerError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: redact(&message.into()).into_owned(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::BadRequest, message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthorized, message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidConfig, message)
    }

    pub fn approval_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ApprovalRequired, message)
    }

    pub fn payload_too_large(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PayloadTooLarge, message)
    }

    pub fn dependency_unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DependencyUnavailable, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn policy_denied(reason: DenyReason) -> Self {
        let details = serde_json::to_value(&reason).ok();
        let mut err = Self::new(ErrorCode::Forbidden, reason.message);
        err.details = details;
        err
    }
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.code.http_status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = ApiError {
            code: self.code,
            message: redact(&self.message).into_owned(),
            details: self.details,
        };
        (status, Json(body)).into_response()
    }
}

impl From<StoreError> for ServerError {
    fn from(err: StoreError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl From<CoreError> for ServerError {
    fn from(err: CoreError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl From<ConfigError> for ServerError {
    fn from(err: ConfigError) -> Self {
        let details = match &err {
            ConfigError::Invalid { issues, .. } => serde_json::to_value(issues).ok(),
            _ => None,
        };
        let mut s = Self::new(ErrorCode::InvalidConfig, err.to_string());
        s.details = details;
        s
    }
}

impl From<AdapterError> for ServerError {
    fn from(err: AdapterError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl From<RuntimeError> for ServerError {
    fn from(err: RuntimeError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl From<InvalidTransition> for ServerError {
    fn from(err: InvalidTransition) -> Self {
        Self::new(ErrorCode::Conflict, err.to_string())
    }
}

impl From<DenyReason> for ServerError {
    fn from(reason: DenyReason) -> Self {
        Self::policy_denied(reason)
    }
}

/// JSON body extractor that converts all rejections into structured
/// [`ApiError`] responses (`400 bad_request` or `413 payload_too_large`),
/// never Axum's default 422 plain-text rejection.
pub struct ApiJson<T>(pub T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ServerError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(ApiJson(value)),
            Err(JsonRejection::BytesRejection(b)) => {
                if b.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    Err(ServerError::payload_too_large(
                        "request body exceeds maximum allowed size",
                    ))
                } else {
                    Err(ServerError::bad_request(b.body_text()))
                }
            }
            Err(other) => Err(ServerError::bad_request(other.body_text())),
        }
    }
}

/// Query extractor returning `400 bad_request` [`ApiError`] on invalid params.
pub struct ApiQuery<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ServerError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(ApiQuery(value)),
            Err(QueryRejection::FailedToDeserializeQueryString(e)) => {
                Err(ServerError::bad_request(e.body_text()))
            }
            Err(other) => Err(ServerError::bad_request(other.body_text())),
        }
    }
}

/// Path extractor returning `400 bad_request` [`ApiError`] on invalid path IDs.
pub struct ApiPath<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ServerError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(ApiPath(value)),
            Err(PathRejection::FailedToDeserializePathParams(e)) => {
                Err(ServerError::bad_request(e.body_text()))
            }
            Err(other) => Err(ServerError::bad_request(other.body_text())),
        }
    }
}
