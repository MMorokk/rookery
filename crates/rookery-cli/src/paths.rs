//! Directory and runtime file path conventions for `rookery`.
//!
//! Default directories follow AGENTS.md / ADR 0001:
//! - Config dir: `~/.config/rookery` (override: `--config-dir` / `ROOKERY_CONFIG_DIR`)
//! - State dir:  `~/.local/state/rookery` (override: `--state-dir` / `ROOKERY_STATE_DIR`)
//! - Workspace:  current working directory (override: `--workspace-dir` / `ROOKERY_WORKSPACE_DIR`)

use std::env;
use std::path::{Path, PathBuf};

use rookery_core::APP_NAME;

/// Filename storing the running daemon's loopback `SocketAddr`.
pub const DAEMON_ADDR_FILE: &str = "daemon.addr";

/// Filename storing the random operator bearer token (`0600` on Unix).
pub const OPERATOR_TOKEN_FILE: &str = "operator.token";

/// Filename for trusted machine configuration inside the config dir.
pub const MACHINE_CONFIG_FILE: &str = "machine.toml";

/// Relative path of the portable workspace manifest inside a workspace.
pub const WORKSPACE_MANIFEST_REL: &str = "config/workspace.toml";

/// Relative path of the dependency lock inside a workspace.
pub const DEPENDENCIES_LOCK_REL: &str = "config/dependencies.lock.toml";

/// Resolved directories used by CLI operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RookeryPaths {
    /// Trusted machine config directory (outside worker-writable repos).
    pub config_dir: PathBuf,
    /// Per-user daemon state and restricted runtime directory.
    pub state_dir: PathBuf,
    /// Portable workspace directory.
    pub workspace_dir: PathBuf,
}

impl RookeryPaths {
    /// Resolve paths from explicit CLI overrides, environment variables, and
    /// standard platform defaults.
    pub fn resolve(
        config_dir: Option<PathBuf>,
        state_dir: Option<PathBuf>,
        workspace_dir: Option<PathBuf>,
    ) -> Self {
        let config_dir = config_dir
            .or_else(|| env_path("ROOKERY_CONFIG_DIR"))
            .unwrap_or_else(default_config_dir);
        let state_dir = state_dir
            .or_else(|| env_path("ROOKERY_STATE_DIR"))
            .unwrap_or_else(default_state_dir);
        let workspace_dir = workspace_dir
            .or_else(|| env_path("ROOKERY_WORKSPACE_DIR"))
            .unwrap_or_else(|| env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

        Self {
            config_dir,
            state_dir,
            workspace_dir,
        }
    }

    /// Trusted machine configuration file path.
    pub fn machine_config(&self) -> PathBuf {
        self.config_dir.join(MACHINE_CONFIG_FILE)
    }

    /// Portable workspace manifest path.
    pub fn workspace_manifest(&self) -> PathBuf {
        self.workspace_dir.join(WORKSPACE_MANIFEST_REL)
    }

    /// Dependency lock path inside the workspace.
    pub fn workspace_deps_lock(&self) -> PathBuf {
        self.workspace_dir.join(DEPENDENCIES_LOCK_REL)
    }

    /// Fallback dependency lock path inside the config dir.
    pub fn config_deps_lock(&self) -> PathBuf {
        self.config_dir.join("dependencies.lock.toml")
    }

    /// Running daemon loopback address file.
    pub fn daemon_addr_file(&self) -> PathBuf {
        self.state_dir.join(DAEMON_ADDR_FILE)
    }

    /// Restricted operator bearer token file (`0600`).
    pub fn operator_token_file(&self) -> PathBuf {
        env_path("ROOKERY_OPERATOR_TOKEN_FILE")
            .unwrap_or_else(|| self.state_dir.join(OPERATOR_TOKEN_FILE))
    }

    /// Locate `dependencies.lock.toml` if explicitly given, in workspace, or in config dir.
    pub fn find_deps_lock(&self, explicit: Option<&Path>) -> Option<PathBuf> {
        if let Some(p) = explicit {
            return Some(p.to_path_buf());
        }
        let ws = self.workspace_deps_lock();
        if ws.is_file() {
            return Some(ws);
        }
        let cfg = self.config_deps_lock();
        if cfg.is_file() {
            return Some(cfg);
        }
        None
    }
}

fn env_path(key: &str) -> Option<PathBuf> {
    env::var_os(key)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn home_dir() -> PathBuf {
    env_path("HOME")
        .or_else(|| env_path("USERPROFILE"))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn default_config_dir() -> PathBuf {
    if let Some(xdg) = env_path("XDG_CONFIG_HOME") {
        return xdg.join(APP_NAME);
    }
    home_dir().join(".config").join(APP_NAME)
}

fn default_state_dir() -> PathBuf {
    if let Some(xdg) = env_path("XDG_STATE_HOME") {
        return xdg.join(APP_NAME);
    }
    home_dir().join(".local").join("state").join(APP_NAME)
}

/// Ensure a directory exists with restricted permissions (`0700` on Unix) for
/// private state/config storage.
pub fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Write a file with owner-only read/write permissions (`0600` on Unix).
pub fn write_private_file(path: &Path, content: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(content)?;
        f.sync_all()?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, content)
    }
}
