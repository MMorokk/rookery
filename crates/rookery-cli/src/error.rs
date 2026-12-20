//! CLI error types and mapping to portable exit codes (ADR 0006).

use rookery_core::api::ApiError;
use rookery_core::error::{ErrorCode, ExitCode};
use rookery_core::redact::redact;
use serde::Serialize;

/// Unified error returned by CLI modules and commands.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    /// Invalid CLI usage or argument combination.
    #[error("{0}")]
    Usage(String),

    /// Invalid configuration, manifest, or scope document.
    #[error("{0}")]
    Config(String),

    /// Denied by policy or archive security rule.
    #[error("{0}")]
    PolicyDenied(String),

    /// Referenced resource not found.
    #[error("{0}")]
    NotFound(String),

    /// Conflicting state (active run using profile, stale revision, existing target dir).
    #[error("{0}")]
    Conflict(String),

    /// Daemon unreachable or not running.
    #[error("{0}")]
    DaemonUnavailable(String),

    /// Authentication failure (missing/invalid/insecure token).
    #[error("{0}")]
    Unauthorized(String),

    /// Operation requires operator approval or clarification.
    #[error("{0}")]
    ApprovalRequired(String),

    /// External dependency missing or incompatible.
    #[error("{0}")]
    Dependency(String),

    /// Structured error returned by the daemon operator API.
    #[error("{}", .0.message)]
    Api(ApiError),

    /// Archive validation or I/O failure.
    #[error("archive error: {0}")]
    Archive(String),

    /// General I/O or internal failure.
    #[error("{0}")]
    Failure(String),
}

impl CliError {
    /// Construct a redacted error from an API error.
    pub fn from_api(mut err: ApiError) -> Self {
        err.message = redact(&err.message).into_owned();
        Self::Api(err)
    }

    /// Portable CLI exit code (ADR 0006).
    pub fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage(_) => ExitCode::Usage,
            Self::Config(_) => ExitCode::Config,
            Self::PolicyDenied(_) => ExitCode::PolicyDenied,
            Self::NotFound(_) => ExitCode::NotFound,
            Self::Conflict(_) => ExitCode::Conflict,
            Self::DaemonUnavailable(_) => ExitCode::DaemonUnavailable,
            Self::Unauthorized(_) => ExitCode::Unauthorized,
            Self::ApprovalRequired(_) => ExitCode::ApprovalRequired,
            Self::Dependency(_) => ExitCode::Dependency,
            Self::Api(api) => api.code.exit_code(),
            Self::Archive(_) => ExitCode::Config,
            Self::Failure(_) => ExitCode::Failure,
        }
    }

    /// Machine-readable error code string for `--json` error output.
    pub fn code_str(&self) -> &'static str {
        match self {
            Self::Usage(_) => "bad_request",
            Self::Config(_) => "invalid_config",
            Self::PolicyDenied(_) => "forbidden",
            Self::NotFound(_) => "not_found",
            Self::Conflict(_) => "conflict",
            Self::DaemonUnavailable(_) => "daemon_unavailable",
            Self::Unauthorized(_) => "unauthorized",
            Self::ApprovalRequired(_) => "approval_required",
            Self::Dependency(_) => "dependency_unavailable",
            Self::Archive(_) => "invalid_archive",
            Self::Failure(_) => "internal",
            Self::Api(api) => error_code_str(api.code),
        }
    }

    /// Redacted human-readable message.
    pub fn redacted_message(&self) -> String {
        redact(&self.to_string()).into_owned()
    }

    /// Optional structured error details (from API errors).
    pub fn details(&self) -> Option<&serde_json::Value> {
        match self {
            Self::Api(api) => api.details.as_ref(),
            _ => None,
        }
    }

    /// Structured JSON representation for `--json` error reporting.
    pub fn to_json_error(&self) -> JsonErrorEnvelope {
        JsonErrorEnvelope {
            error: JsonErrorBody {
                code: self.code_str().to_owned(),
                exit_code: self.exit_code().code(),
                message: self.redacted_message(),
                details: self.details().cloned(),
            },
        }
    }
}

/// JSON error envelope emitted when `--json` is active and a command fails.
#[derive(Debug, Clone, Serialize)]
pub struct JsonErrorEnvelope {
    /// Error object.
    pub error: JsonErrorBody,
}

/// Inner JSON error payload.
#[derive(Debug, Clone, Serialize)]
pub struct JsonErrorBody {
    /// Machine-readable error code.
    pub code: String,
    /// Portable CLI exit code.
    pub exit_code: u8,
    /// Redacted error message.
    pub message: String,
    /// Optional structured details.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

fn error_code_str(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::BadRequest => "bad_request",
        ErrorCode::Unauthorized => "unauthorized",
        ErrorCode::Forbidden => "forbidden",
        ErrorCode::NotFound => "not_found",
        ErrorCode::Conflict => "conflict",
        ErrorCode::InvalidConfig => "invalid_config",
        ErrorCode::ApprovalRequired => "approval_required",
        ErrorCode::PayloadTooLarge => "payload_too_large",
        ErrorCode::RateLimited => "rate_limited",
        ErrorCode::DependencyUnavailable => "dependency_unavailable",
        ErrorCode::Internal => "internal",
        _ => "internal",
    }
}

impl From<rookery_core::config::ConfigError> for CliError {
    fn from(err: rookery_core::config::ConfigError) -> Self {
        Self::Config(redact(&err.to_string()).into_owned())
    }
}

impl From<rookery_core::ids::IdError> for CliError {
    fn from(err: rookery_core::ids::IdError) -> Self {
        Self::Usage(err.to_string())
    }
}

impl From<std::io::Error> for CliError {
    fn from(err: std::io::Error) -> Self {
        Self::Failure(redact(&err.to_string()).into_owned())
    }
}

/// Convenience result alias for CLI operations.
pub type CliResult<T> = Result<T, CliError>;
