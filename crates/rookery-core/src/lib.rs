//! `rookery-core` — the contract every rookery crate builds on.
//!
//! * [`ids`], [`timestamp`], [`digest`] — identifiers, time and content digests.
//! * [`domain`] — runs, tasks, workers, messages, events, plans, reviews,
//!   approvals, budgets, scopes, profiles and the route catalog.
//! * [`config`] — versioned portable manifest + trusted machine config,
//!   validation and conservative authorization.
//! * [`policy`] — typed policy decisions over configuration.
//! * [`traits`] — `Store`, `ProviderAdapter`, `RuntimeManager`, `Clock`.
//! * [`api`] — versioned operator/worker API DTOs.
//! * [`redact`] — secret redaction for strings and tracing output.
//! * [`resilience`] — typed incident contract and Retry-After parsing.
//! * [`error`] — error types, API error codes and CLI exit codes.
//!
//! Dependency rule: this crate depends on no provider SDK, UI framework,
//! database driver or container engine (ADR 0001).

#![warn(missing_docs)]

pub mod api;
pub mod budget;
pub mod config;
pub mod digest;
pub mod domain;
pub mod error;
pub mod ids;
pub mod planning;
pub mod policy;
pub mod redact;
pub mod resilience;
pub mod routing;
pub mod security;
pub mod timestamp;
pub mod traits;

pub use error::{Error, ExitCode};

/// Product / binary name. Also the directory name under platform config and
/// state dirs (e.g. `~/.config/rookery`, `~/.local/state/rookery`).
pub const APP_NAME: &str = "rookery";

/// Prefix for every environment variable the product reads (e.g. `ROOKERY_STATE_DIR`).
pub const ENV_PREFIX: &str = "ROOKERY_";
