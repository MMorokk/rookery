//! Idempotent workspace and machine configuration initialization (`rookery init`).
//!
//! Writes starter portable manifests, swarm presets, dependency lock, and a
//! restricted (`0600`) machine config template without modifying existing user
//! files (unless `--force`) or touching global provider CLI installations.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::{CliError, CliResult};
use crate::paths::{ensure_private_dir, write_private_file, RookeryPaths};

/// Embedded default workspace manifest template.
pub const EXAMPLE_WORKSPACE_TOML: &str = include_str!("../../../config/workspace.example.toml");

/// Embedded default machine config template.
pub const EXAMPLE_MACHINE_TOML: &str = include_str!("../../../config/machine.example.toml");

/// Embedded default dependency lock.
pub const DEFAULT_DEPS_LOCK_TOML: &str = include_str!("../../../config/dependencies.lock.toml");

/// Embedded portable team presets (`swarms/*.toml`).
pub const STARTER_SWARMS: &[(&str, &str)] = &[
    (
        "adaptive.toml",
        include_str!("../../../swarms/adaptive.toml"),
    ),
    (
        "cybersecurity.toml",
        include_str!("../../../swarms/cybersecurity.toml"),
    ),
    ("feature.toml", include_str!("../../../swarms/feature.toml")),
    ("hybrid.toml", include_str!("../../../swarms/hybrid.toml")),
    (
        "local-only.toml",
        include_str!("../../../swarms/local-only.toml"),
    ),
];

/// Result of `rookery init`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitReport {
    /// Target portable workspace directory.
    pub workspace_dir: String,
    /// Trusted machine config directory.
    pub config_dir: String,
    /// Per-user daemon state directory.
    pub state_dir: String,
    /// Files created or updated.
    pub created: Vec<String>,
    /// Existing files preserved without modification.
    pub skipped: Vec<String>,
    /// Suggested next commands for the operator.
    pub next_steps: Vec<String>,
}

/// Execute `rookery init` idempotently.
pub fn run_init(paths: &RookeryPaths, force: bool) -> CliResult<InitReport> {
    std::fs::create_dir_all(paths.workspace_dir.join("config"))?;
    std::fs::create_dir_all(paths.workspace_dir.join("swarms"))?;
    std::fs::create_dir_all(paths.workspace_dir.join("skills"))?;
    ensure_private_dir(&paths.config_dir)?;
    ensure_private_dir(&paths.state_dir)?;

    let mut created = Vec::new();
    let mut skipped = Vec::new();

    write_workspace_file(
        &paths.workspace_manifest(),
        EXAMPLE_WORKSPACE_TOML,
        force,
        &mut created,
        &mut skipped,
    )?;

    write_workspace_file(
        &paths.workspace_deps_lock(),
        DEFAULT_DEPS_LOCK_TOML,
        force,
        &mut created,
        &mut skipped,
    )?;

    for (name, content) in STARTER_SWARMS {
        let dest = paths.workspace_dir.join("swarms").join(name);
        write_workspace_file(&dest, content, force, &mut created, &mut skipped)?;
    }

    let machine_path = paths.machine_config();
    if machine_path.exists() && !force {
        skipped.push(machine_path.display().to_string());
    } else {
        write_private_file(&machine_path, EXAMPLE_MACHINE_TOML.as_bytes()).map_err(|e| {
            CliError::Failure(format!(
                "failed to write machine config `{}`: {e}",
                machine_path.display()
            ))
        })?;
        created.push(machine_path.display().to_string());
    }

    Ok(InitReport {
        workspace_dir: paths.workspace_dir.display().to_string(),
        config_dir: paths.config_dir.display().to_string(),
        state_dir: paths.state_dir.display().to_string(),
        created,
        skipped,
        next_steps: vec![
            format!(
                "Edit `{}` to bind local project repository paths, runtimes, and accounts",
                machine_path.display()
            ),
            "Run `rookery doctor` to inspect installed tools and configuration".to_owned(),
            "Run `rookery deps plan` to review external harness dependencies".to_owned(),
        ],
    })
}

fn write_workspace_file(
    path: &Path,
    content: &str,
    force: bool,
    created: &mut Vec<String>,
    skipped: &mut Vec<String>,
) -> CliResult<()> {
    if path.exists() && !force {
        skipped.push(path.display().to_string());
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, content)
        .map_err(|e| CliError::Failure(format!("failed to write `{}`: {e}", path.display())))?;
    created.push(path.display().to_string());
    Ok(())
}
