//! Versioned API DTOs shared by the daemon (`rookery-server`), the CLI, the TUI
//! and the web dashboard (`docs/contracts/operator-api.md`,
//! `docs/contracts/worker-api.md`).
//!
//! * [`operator`] — loopback operator API under [`OPERATOR_PREFIX`],
//!   authenticated with the operator bearer token (header only, never URL/argv).
//! * [`worker`] — narrowly scoped worker API under [`WORKER_PREFIX`],
//!   authenticated with a short-lived per-worker credential; mirrors the MCP
//!   peer tools. The daemon derives the caller from the credential, never from
//!   a request field.
//!
//! Path constants use Axum 0.8 `{param}` syntax. Changes after v1 must be
//! additive (new endpoints, new optional fields).

pub mod operator;
pub mod worker;

use serde::{Deserialize, Serialize};

pub use crate::error::ErrorCode;

/// API version segment.
pub const API_VERSION: &str = "v1";
/// Operator API path prefix.
pub const OPERATOR_PREFIX: &str = "/v1";
/// Worker API path prefix.
pub const WORKER_PREFIX: &str = "/worker/v1";
/// Header carrying the operator or worker bearer credential.
pub const AUTH_HEADER: &str = "authorization";
/// Maximum accepted request body (bytes).
pub const MAX_REQUEST_BYTES: usize = 256 * 1024;

/// Error body for every non-2xx response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiError {
    /// Machine-readable code (maps to HTTP status and CLI exit code).
    pub code: ErrorCode,
    /// Redacted human-readable message.
    pub message: String,
    /// Optional structured detail (e.g. config issues, deny code).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// Cursor page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T> {
    /// Items.
    pub items: Vec<T>,
    /// Cursor for the next page, if more items exist.
    pub next_cursor: Option<u64>,
}

/// Empty success body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Ack {
    /// Always true.
    pub ok: bool,
}
