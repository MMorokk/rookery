//! Error types, API error codes and portable CLI exit codes (ADR 0006).

use serde::{Deserialize, Serialize};

use crate::config::ConfigError;
use crate::ids::IdError;
use crate::policy::DenyReason;
use crate::traits::adapter::AdapterError;
use crate::traits::runtime::RuntimeError;
use crate::traits::store::StoreError;

/// An illegal state-machine transition.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("illegal {entity} transition {from} -> {to}")]
pub struct InvalidTransition {
    /// Entity, e.g. `task`.
    pub entity: &'static str,
    /// From state (debug form).
    pub from: String,
    /// To state (debug form).
    pub to: String,
}

/// Portable process exit codes for `swarmctl` (stable contract; documented in
/// `docs/contracts/operator-api.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitCode {
    /// 0 — success.
    Success,
    /// 1 — unspecified failure.
    Failure,
    /// 2 — invalid command-line usage.
    Usage,
    /// 3 — invalid configuration/manifest.
    Config,
    /// 4 — denied by policy.
    PolicyDenied,
    /// 5 — referenced entity not found.
    NotFound,
    /// 6 — conflicting state (e.g. profile in use, stale revision).
    Conflict,
    /// 7 — daemon not reachable.
    DaemonUnavailable,
    /// 8 — authentication failed.
    Unauthorized,
    /// 9 — operation waits for an approval or clarification.
    ApprovalRequired,
    /// 10 — missing or incompatible external dependency.
    Dependency,
    /// 130 — interrupted by the user (SIGINT).
    Interrupted,
}

impl ExitCode {
    /// Numeric code.
    pub fn code(self) -> u8 {
        match self {
            Self::Success => 0,
            Self::Failure => 1,
            Self::Usage => 2,
            Self::Config => 3,
            Self::PolicyDenied => 4,
            Self::NotFound => 5,
            Self::Conflict => 6,
            Self::DaemonUnavailable => 7,
            Self::Unauthorized => 8,
            Self::ApprovalRequired => 9,
            Self::Dependency => 10,
            Self::Interrupted => 130,
        }
    }
}

/// Machine-readable API error code (operator and worker APIs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorCode {
    /// Malformed request.
    BadRequest,
    /// Missing/invalid credential.
    Unauthorized,
    /// Authenticated but not permitted (policy or scope).
    Forbidden,
    /// Entity not found.
    NotFound,
    /// State conflict.
    Conflict,
    /// Invalid configuration.
    InvalidConfig,
    /// Waiting for approval/clarification.
    ApprovalRequired,
    /// Request body too large.
    PayloadTooLarge,
    /// Rate-limited / backpressure.
    RateLimited,
    /// External dependency (provider CLI, endpoint) unavailable.
    DependencyUnavailable,
    /// Internal error.
    Internal,
}

impl ErrorCode {
    /// HTTP status to use.
    pub fn http_status(self) -> u16 {
        match self {
            Self::BadRequest => 400,
            Self::Unauthorized => 401,
            Self::Forbidden => 403,
            Self::NotFound => 404,
            Self::Conflict | Self::ApprovalRequired => 409,
            Self::PayloadTooLarge => 413,
            Self::InvalidConfig => 422,
            Self::RateLimited => 429,
            Self::DependencyUnavailable => 503,
            Self::Internal => 500,
        }
    }

    /// CLI exit code for a client receiving this error.
    pub fn exit_code(self) -> ExitCode {
        match self {
            Self::BadRequest => ExitCode::Usage,
            Self::Unauthorized => ExitCode::Unauthorized,
            Self::Forbidden => ExitCode::PolicyDenied,
            Self::NotFound => ExitCode::NotFound,
            Self::Conflict => ExitCode::Conflict,
            Self::InvalidConfig => ExitCode::Config,
            Self::ApprovalRequired => ExitCode::ApprovalRequired,
            Self::DependencyUnavailable => ExitCode::Dependency,
            Self::PayloadTooLarge | Self::RateLimited | Self::Internal => ExitCode::Failure,
        }
    }
}

/// Top-level error for orchestration code.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Configuration invalid.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// Identifier invalid.
    #[error(transparent)]
    Id(#[from] IdError),
    /// Illegal transition.
    #[error(transparent)]
    Transition(#[from] InvalidTransition),
    /// Denied by policy.
    #[error("denied by policy: {0}")]
    PolicyDenied(DenyReason),
    /// Needs approval.
    #[error("approval required: {0}")]
    ApprovalRequired(String),
    /// Storage error.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Adapter error.
    #[error(transparent)]
    Adapter(#[from] AdapterError),
    /// Runtime error.
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    /// I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    /// API error code for this error.
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::Config(_) => ErrorCode::InvalidConfig,
            Self::Id(_) => ErrorCode::BadRequest,
            Self::Transition(_) => ErrorCode::Conflict,
            Self::PolicyDenied(_) => ErrorCode::Forbidden,
            Self::ApprovalRequired(_) => ErrorCode::ApprovalRequired,
            Self::Store(e) => e.code(),
            Self::Adapter(_) | Self::Runtime(_) => ErrorCode::DependencyUnavailable,
            Self::Io(_) => ErrorCode::Internal,
        }
    }

    /// CLI exit code for this error.
    pub fn exit_code(&self) -> ExitCode {
        self.code().exit_code()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_are_stable() {
        let expected = [
            (ExitCode::Success, 0),
            (ExitCode::Failure, 1),
            (ExitCode::Usage, 2),
            (ExitCode::Config, 3),
            (ExitCode::PolicyDenied, 4),
            (ExitCode::NotFound, 5),
            (ExitCode::Conflict, 6),
            (ExitCode::DaemonUnavailable, 7),
            (ExitCode::Unauthorized, 8),
            (ExitCode::ApprovalRequired, 9),
            (ExitCode::Dependency, 10),
            (ExitCode::Interrupted, 130),
        ];
        for (c, n) in expected {
            assert_eq!(c.code(), n, "{c:?}");
        }
    }

    #[test]
    fn error_codes_map_to_http_and_exit() {
        assert_eq!(ErrorCode::Forbidden.http_status(), 403);
        assert_eq!(ErrorCode::Forbidden.exit_code(), ExitCode::PolicyDenied);
        assert_eq!(ErrorCode::InvalidConfig.exit_code(), ExitCode::Config);
    }
}
