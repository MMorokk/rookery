//! Versioned configuration (spec 6.5, ADR 0005).
//!
//! * [`WorkspaceManifest`] — portable, checked into Git: projects (requested
//!   limits) and team presets (roles, routing, plan review). Contains no
//!   accounts, endpoints, executable paths or secrets.
//! * [`MachineConfig`] — trusted, user-owned, outside worker-writable
//!   repositories: profile bindings to accounts/runtimes, local model
//!   endpoints, the model route catalog and maximum project policy.
//! * [`authorize`] merges them conservatively into an [`EffectivePolicy`]: the
//!   manifest may only request equal or tighter permissions, and a role can
//!   only name a logical profile/route — never an account or endpoint.
//! * [`DependencyLock`] — pinned external tool versions (`config/dependencies.lock.toml`).
//!
//! All files carry `schema_version`; only [`SCHEMA_VERSION`] is accepted.

mod access;
mod authorize;
mod deps;
mod machine;
mod resilience;
mod workspace;

use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub use access::AccessProblem;
pub use authorize::{authorize, EffectivePolicy, ResolvedRole, RouteSelection};
pub use deps::{DependencyLock, ToolPin};
pub use machine::{
    DaemonConfig, InferenceBackend, LocalFallback, LocalModelConfig, MachineConfig, OciEngine,
    ProfileBinding, RouteConfig, RuntimeConfig, RuntimeKind,
};
pub use resilience::{
    AccountPool, EfficiencyPolicy, EfficiencyProfile, FailoverStrategy, ResiliencePolicy, UsageCap,
};
pub use workspace::{
    ClassifierKind, PlanApproval, PlanReviewConfig, ProjectPolicy, RoleRouting, RoleSpec,
    RoutingStrategy, SecurityPresetConfig, TeamPreset, TeamRouting, WorkspaceManifest,
};

/// The only configuration schema version this build understands.
pub const SCHEMA_VERSION: u32 = 1;

/// One actionable validation problem.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigIssue {
    /// Dotted TOML path, e.g. `teams.feature.roles.lead.profile`.
    pub path: String,
    /// What is wrong and how to fix it.
    pub message: String,
}

impl ConfigIssue {
    pub(crate) fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

/// Configuration error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// TOML syntax or type error (includes unknown fields).
    #[error("{source_name}: {message}")]
    Parse {
        /// File name or label.
        source_name: String,
        /// Parser message (includes line/column).
        message: String,
    },
    /// Missing or unsupported `schema_version`.
    #[error(
        "{source_name}: unsupported schema_version {found:?}; this build supports {supported}"
    )]
    UnsupportedSchema {
        /// File name or label.
        source_name: String,
        /// Version found (None if missing).
        found: Option<i64>,
        /// Supported version.
        supported: u32,
    },
    /// Semantic validation failed.
    #[error("{source_name}: {} problem(s):\n{}", issues.len(), format_issues(issues))]
    Invalid {
        /// File name or label.
        source_name: String,
        /// All problems found (not just the first).
        issues: Vec<ConfigIssue>,
    },
}

impl ConfigError {
    /// The issues, if this is a validation error.
    pub fn issues(&self) -> &[ConfigIssue] {
        match self {
            Self::Invalid { issues, .. } => issues,
            _ => &[],
        }
    }
}

fn format_issues(issues: &[ConfigIssue]) -> String {
    issues
        .iter()
        .map(|i| format!("  - {i}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Parse TOML after checking `schema_version`, so a newer file yields a clear
/// version error instead of confusing unknown-field errors.
pub(crate) fn parse_versioned<T: DeserializeOwned>(
    text: &str,
    source_name: &str,
) -> Result<T, ConfigError> {
    let table: toml::Table = toml::from_str(text).map_err(|e| ConfigError::Parse {
        source_name: source_name.to_owned(),
        message: e.to_string(),
    })?;
    let found = table.get("schema_version").and_then(|v| v.as_integer());
    if found != Some(i64::from(SCHEMA_VERSION)) {
        return Err(ConfigError::UnsupportedSchema {
            source_name: source_name.to_owned(),
            found,
            supported: SCHEMA_VERSION,
        });
    }
    toml::from_str(text).map_err(|e| ConfigError::Parse {
        source_name: source_name.to_owned(),
        message: e.to_string(),
    })
}

pub(crate) fn finish(source_name: &str, issues: Vec<ConfigIssue>) -> Result<(), ConfigError> {
    if issues.is_empty() {
        Ok(())
    } else {
        Err(ConfigError::Invalid {
            source_name: source_name.to_owned(),
            issues,
        })
    }
}
