//! Pinned external tool versions (`config/dependencies.lock.toml`), consumed
//! by `rookery doctor` / `deps plan` / `deps install`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{finish, parse_versioned, ConfigError, ConfigIssue};
use crate::domain::provider::HarnessKind;

/// One pinned tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolPin {
    /// Executable name looked up on PATH (or overridden per binding).
    pub executable: String,
    /// Pinned version (`MAJOR.MINOR.PATCH`), matched against the version token
    /// in the tool's output (e.g. `codex-cli 0.174.0`, `opencode v2.5.0`);
    /// `None` = not yet pinned (only allowed for non-harness tools).
    #[serde(default)]
    pub version: Option<String>,
    /// Arguments that print the version.
    #[serde(default = "version_args")]
    pub version_args: Vec<String>,
    /// Harness this tool provides, if any.
    #[serde(default)]
    pub harness: Option<HarnessKind>,
    /// Whether the core product needs it (vs. optional).
    #[serde(default)]
    pub required: bool,
    /// Reviewed installation hint shown by `deps plan`.
    pub install: String,
    /// Whether protocol conformance against this exact version has been verified.
    #[serde(default)]
    pub verified: bool,
}

fn version_args() -> Vec<String> {
    vec!["--version".to_owned()]
}

/// The dependency lock file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DependencyLock {
    /// Must equal [`super::SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Tools keyed by logical name.
    pub tools: BTreeMap<String, ToolPin>,
}

impl DependencyLock {
    /// Parse and validate.
    pub fn from_toml_str(text: &str, source_name: &str) -> Result<Self, ConfigError> {
        let lock: Self = parse_versioned(text, source_name)?;
        let mut issues = Vec::new();
        for (name, t) in &lock.tools {
            if t.executable.is_empty() || t.executable.contains(char::is_whitespace) {
                issues.push(ConfigIssue::new(
                    format!("tools.{name}.executable"),
                    "must be a single executable name or path",
                ));
            }
            if t.harness.is_some() && t.version.is_none() {
                issues.push(ConfigIssue::new(
                    format!("tools.{name}.version"),
                    "a harness tool must pin the `version` its adapter is built against",
                ));
            }
            if t.verified && t.version.is_none() {
                issues.push(ConfigIssue::new(
                    format!("tools.{name}.verified"),
                    "a tool cannot be verified without a pinned `version`",
                ));
            }
        }
        for h in HarnessKind::ALL {
            if !lock.tools.values().any(|t| t.harness == Some(h)) {
                issues.push(ConfigIssue::new(
                    "tools",
                    format!("no tool provides harness `{h}`"),
                ));
            }
        }
        finish(source_name, issues)?;
        Ok(lock)
    }
}
