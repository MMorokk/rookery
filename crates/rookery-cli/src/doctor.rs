//! Diagnostics (`rookery doctor`) and dependency inspection (`rookery deps plan` / `install`).
//!
//! Driven by `config/dependencies.lock.toml` (spec 6.4, 11.1, 11.3).
//! External executables are invoked only via argument arrays (never shell
//! interpolation) with a bounded timeout, and all output is redacted.

use std::env;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;

use regex::Regex;
use rookery_core::api::operator::{CheckStatus, DoctorCheck, DoctorReport};
use rookery_core::config::{DependencyLock, MachineConfig, ToolPin, WorkspaceManifest};
use rookery_core::redact::redact;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::time::timeout;

use crate::client::OperatorClient;
use crate::error::{CliError, CliResult};
use crate::init::DEFAULT_DEPS_LOCK_TOML;
use crate::paths::RookeryPaths;

const TOOL_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

static SEMVER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^0-9A-Za-z])v?(\d+\.\d+\.\d+)\b").expect("semver regex compiles")
});

/// Observed state of one tool from `dependencies.lock.toml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolInstallState {
    /// Executable found and version matches pinned version (or no version pin).
    Satisfied,
    /// Executable found, but version differs from pinned version or could not be parsed.
    VersionMismatch,
    /// Executable not found on `PATH`.
    Missing,
    /// Executable found, but probing its version failed or timed out.
    ProbeFailed,
}

/// Inspection result for one pinned tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolInspection {
    /// Logical tool name from `[tools.<name>]`.
    pub name: String,
    /// Executable name or path.
    pub executable: String,
    /// Resolved absolute path if found on `PATH`.
    pub resolved_path: Option<String>,
    /// Required vs optional tool.
    pub required: bool,
    /// Pinned version from the lockfile, if any.
    pub pinned_version: Option<String>,
    /// Observed version parsed from tool output, if any.
    pub observed_version: Option<String>,
    /// Whether adapter conformance has been marked verified for the pinned version.
    pub verified_in_lock: bool,
    /// Inspection outcome.
    pub state: ToolInstallState,
    /// Reviewed installation instruction with `<pinned version>` expanded.
    pub install_hint: String,
    /// Sanitized detail note.
    pub detail: String,
}

/// Output of `rookery deps plan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepsPlanReport {
    /// Source of the dependency lock (`path` or `embedded:config/dependencies.lock.toml`).
    pub lock_source: String,
    /// Schema version of the lockfile.
    pub schema_version: u32,
    /// Inspected tools in deterministic order.
    pub tools: Vec<ToolInspection>,
    /// Count of missing required tools.
    pub required_missing: usize,
    /// Count of missing optional tools.
    pub optional_missing: usize,
    /// Count of version mismatches or failed probes.
    pub version_mismatches: usize,
}

/// Action entry for `rookery deps install`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepInstallAction {
    /// Logical tool name.
    pub tool: String,
    /// Whether this tool is required.
    pub required: bool,
    /// Current state (`missing`, `version_mismatch`, `probe_failed`).
    pub state: ToolInstallState,
    /// Exact reviewed installation instruction for the operator.
    pub instruction: String,
}

/// Output of `rookery deps install`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepsInstallReport {
    /// Source of the dependency lock.
    pub lock_source: String,
    /// Whether `--yes` acknowledgement was provided.
    pub acknowledged: bool,
    /// Tools already satisfied on this machine.
    pub satisfied: Vec<String>,
    /// Required tools still missing or unusable.
    pub missing_required: Vec<String>,
    /// Pending reviewed install actions (never executed blindly via a shell).
    pub actions: Vec<DepInstallAction>,
    /// Summary message explaining the result.
    pub message: String,
}

/// Load and validate `dependencies.lock.toml` from `--lock`, workspace, config
/// dir, or the embedded default lockfile.
pub fn load_dependency_lock(
    paths: &RookeryPaths,
    explicit_lock: Option<&Path>,
) -> CliResult<(String, DependencyLock)> {
    if let Some(lock_path) = paths.find_deps_lock(explicit_lock) {
        let source = lock_path.display().to_string();
        let text = std::fs::read_to_string(&lock_path)
            .map_err(|e| CliError::Config(format!("cannot read `{source}`: {e}")))?;
        let lock = DependencyLock::from_toml_str(&text, &source)?;
        Ok((source, lock))
    } else {
        let source = "embedded:config/dependencies.lock.toml".to_owned();
        let lock = DependencyLock::from_toml_str(DEFAULT_DEPS_LOCK_TOML, &source)?;
        Ok((source, lock))
    }
}

/// Inspect all tools defined in `lock` against `search_path` (or the ambient `PATH`).
pub async fn inspect_dependencies(
    lock_source: String,
    lock: &DependencyLock,
    search_path: Option<&std::ffi::OsStr>,
) -> DepsPlanReport {
    let mut tools = Vec::with_capacity(lock.tools.len());
    let mut required_missing = 0usize;
    let mut optional_missing = 0usize;
    let mut version_mismatches = 0usize;

    for (name, pin) in &lock.tools {
        let inspection = inspect_tool(name, pin, search_path).await;
        match inspection.state {
            ToolInstallState::Missing => {
                if pin.required {
                    required_missing += 1;
                } else {
                    optional_missing += 1;
                }
            }
            ToolInstallState::VersionMismatch | ToolInstallState::ProbeFailed => {
                version_mismatches += 1;
            }
            ToolInstallState::Satisfied => {}
        }
        tools.push(inspection);
    }

    DepsPlanReport {
        lock_source,
        schema_version: lock.schema_version,
        tools,
        required_missing,
        optional_missing,
        version_mismatches,
    }
}

/// Build the `rookery deps install` report without blindly running shell
/// commands from a lockfile.
pub async fn run_deps_install(
    paths: &RookeryPaths,
    explicit_lock: Option<&Path>,
    tool_filter: Option<&str>,
    acknowledged: bool,
    search_path: Option<&std::ffi::OsStr>,
) -> CliResult<DepsInstallReport> {
    let (lock_source, lock) = load_dependency_lock(paths, explicit_lock)?;
    if let Some(filter) = tool_filter {
        if !lock.tools.contains_key(filter) {
            return Err(CliError::NotFound(format!(
                "tool `{filter}` is not defined in `{lock_source}`"
            )));
        }
    }

    let plan = inspect_dependencies(lock_source.clone(), &lock, search_path).await;
    let mut satisfied = Vec::new();
    let mut missing_required = Vec::new();
    let mut actions = Vec::new();

    for t in plan.tools {
        if let Some(filter) = tool_filter {
            if t.name != filter {
                continue;
            }
        }
        if t.state == ToolInstallState::Satisfied {
            satisfied.push(t.name);
        } else {
            if t.required {
                missing_required.push(t.name.clone());
            }
            actions.push(DepInstallAction {
                tool: t.name,
                required: t.required,
                state: t.state,
                instruction: t.install_hint,
            });
        }
    }

    let message = if actions.is_empty() {
        "All selected dependencies are already satisfied.".to_owned()
    } else if acknowledged {
        "External tool installations are opt-in and never run shell scripts implicitly; \
         execute the reviewed per-tool commands below or provision them via your Nix dev shell."
            .to_owned()
    } else {
        "Preview only (no changes made). Review the required commands below, install via \
         your package manager or Nix dev shell, or re-run with `--yes` to confirm."
            .to_owned()
    };

    Ok(DepsInstallReport {
        lock_source,
        acknowledged,
        satisfied,
        missing_required,
        actions,
        message,
    })
}

/// Run `rookery doctor`: local checks (lockfile, tools, config files,
/// permissions) merged with `GET /v1/doctor` if the daemon is reachable.
pub async fn run_doctor(
    paths: &RookeryPaths,
    endpoint_override: Option<&str>,
    explicit_lock: Option<&Path>,
    search_path: Option<&std::ffi::OsStr>,
) -> DoctorReport {
    let mut checks = Vec::new();

    // 1. Dependency lock and external tools.
    match load_dependency_lock(paths, explicit_lock) {
        Ok((source, lock)) => {
            checks.push(DoctorCheck {
                name: "config.dependencies_lock".to_owned(),
                status: CheckStatus::Ok,
                detail: format!("loaded `{source}` (schema_version {})", lock.schema_version),
                remedy: None,
            });
            let plan = inspect_dependencies(source, &lock, search_path).await;
            for t in plan.tools {
                checks.push(tool_to_doctor_check(&t));
            }
        }
        Err(err) => {
            checks.push(DoctorCheck {
                name: "config.dependencies_lock".to_owned(),
                status: CheckStatus::Fail,
                detail: err.redacted_message(),
                remedy: Some(
                    "Fix or reinitialize `config/dependencies.lock.toml` with `rookery init`."
                        .to_owned(),
                ),
            });
        }
    }

    // 2. Portable workspace manifest + swarm presets.
    check_workspace_manifest(paths, &mut checks);

    // 3. Trusted machine config + permissions.
    check_machine_config(paths, &mut checks);

    // 4. State directory + permissions.
    check_state_dir(paths, &mut checks);

    // 5. Optional daemon check (merges `GET /v1/doctor` when daemon is reachable).
    match OperatorClient::connect_or_start(paths, endpoint_override, None).await {
        Ok(client) => match client.doctor().await {
            Ok(daemon_report) => {
                checks.push(DoctorCheck {
                    name: "daemon.reachable".to_owned(),
                    status: CheckStatus::Ok,
                    detail: format!("connected to operator API at {}", client.addr()),
                    remedy: None,
                });
                for mut c in daemon_report.checks {
                    c.detail = redact(&c.detail).into_owned();
                    checks.push(c);
                }
            }
            Err(err) => {
                checks.push(DoctorCheck {
                    name: "daemon.reachable".to_owned(),
                    status: CheckStatus::Warn,
                    detail: format!("daemon check failed: {}", err.redacted_message()),
                    remedy: Some("Verify daemon health with `rookery daemon status`.".to_owned()),
                });
            }
        },
        Err(err) => {
            checks.push(DoctorCheck {
                name: "daemon.reachable".to_owned(),
                status: CheckStatus::Warn,
                detail: format!("daemon not reachable ({})", err.redacted_message()),
                remedy: Some("Start the daemon with `rookery daemon start`.".to_owned()),
            });
        }
    }

    DoctorReport { checks }
}

fn check_workspace_manifest(paths: &RookeryPaths, checks: &mut Vec<DoctorCheck>) {
    let manifest_path = paths.workspace_manifest();
    if !manifest_path.is_file() {
        checks.push(DoctorCheck {
            name: "config.workspace".to_owned(),
            status: CheckStatus::Warn,
            detail: format!("no workspace manifest at `{}`", manifest_path.display()),
            remedy: Some("Run `rookery init` to create starter workspace manifests.".to_owned()),
        });
        return;
    }
    let source = manifest_path.display().to_string();
    let text = match std::fs::read_to_string(&manifest_path) {
        Ok(t) => t,
        Err(e) => {
            checks.push(DoctorCheck {
                name: "config.workspace".to_owned(),
                status: CheckStatus::Fail,
                detail: format!("cannot read `{source}`: {e}"),
                remedy: Some("Check file permissions on the workspace manifest.".to_owned()),
            });
            return;
        }
    };
    let mut manifest = match WorkspaceManifest::from_toml_str(&text, &source) {
        Ok(m) => m,
        Err(e) => {
            checks.push(DoctorCheck {
                name: "config.workspace".to_owned(),
                status: CheckStatus::Fail,
                detail: redact(&e.to_string()).into_owned(),
                remedy: Some("Fix validation errors in `config/workspace.toml`.".to_owned()),
            });
            return;
        }
    };

    // Validate any swarm presets alongside the workspace manifest.
    let swarms_dir = paths.workspace_dir.join("swarms");
    let mut preset_count = 0usize;
    if let Ok(entries) = std::fs::read_dir(&swarms_dir) {
        let mut preset_paths: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|d| d.path()))
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("toml"))
            .collect();
        preset_paths.sort();
        for p in preset_paths {
            let pname = p.display().to_string();
            match std::fs::read_to_string(&p)
                .map_err(|e| e.to_string())
                .and_then(|s| {
                    WorkspaceManifest::from_toml_str(&s, &pname).map_err(|e| e.to_string())
                })
                .and_then(|preset| {
                    manifest
                        .merge_preset(preset, &pname)
                        .map_err(|e| e.to_string())
                }) {
                Ok(()) => preset_count += 1,
                Err(err) => {
                    checks.push(DoctorCheck {
                        name: "config.workspace".to_owned(),
                        status: CheckStatus::Fail,
                        detail: redact(&err).into_owned(),
                        remedy: Some(format!("Fix validation errors in `{pname}`.")),
                    });
                    return;
                }
            }
        }
    }

    checks.push(DoctorCheck {
        name: "config.workspace".to_owned(),
        status: CheckStatus::Ok,
        detail: format!(
            "valid `{source}` ({} project(s), {} team preset(s))",
            manifest.projects.len(),
            preset_count + manifest.teams.len().saturating_sub(preset_count)
        ),
        remedy: None,
    });
}

fn check_machine_config(paths: &RookeryPaths, checks: &mut Vec<DoctorCheck>) {
    let machine_path = paths.machine_config();
    if !machine_path.is_file() {
        checks.push(DoctorCheck {
            name: "config.machine".to_owned(),
            status: CheckStatus::Warn,
            detail: format!("no trusted machine config at `{}`", machine_path.display()),
            remedy: Some("Run `rookery init` and configure your machine bindings.".to_owned()),
        });
        return;
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(&machine_path) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                checks.push(DoctorCheck {
                    name: "config.machine.permissions".to_owned(),
                    status: CheckStatus::Warn,
                    detail: format!(
                        "`{}` has mode {:04o}; recommended 0600",
                        machine_path.display(),
                        mode
                    ),
                    remedy: Some(format!("Run `chmod 600 {}`.", machine_path.display())),
                });
            }
        }
    }

    let source = machine_path.display().to_string();
    match std::fs::read_to_string(&machine_path)
        .map_err(|e| e.to_string())
        .and_then(|s| MachineConfig::from_toml_str(&s, &source).map_err(|e| e.to_string()))
    {
        Ok(cfg) => checks.push(DoctorCheck {
            name: "config.machine".to_owned(),
            status: CheckStatus::Ok,
            detail: format!(
                "valid `{source}` ({} binding(s), {} route(s), {} project(s))",
                cfg.bindings.len(),
                cfg.model_routes.len(),
                cfg.projects.len()
            ),
            remedy: None,
        }),
        Err(err) => checks.push(DoctorCheck {
            name: "config.machine".to_owned(),
            status: CheckStatus::Fail,
            detail: redact(&err).into_owned(),
            remedy: Some(format!("Fix validation errors in `{source}`.")),
        }),
    }
}

fn check_state_dir(paths: &RookeryPaths, checks: &mut Vec<DoctorCheck>) {
    if !paths.state_dir.exists() {
        checks.push(DoctorCheck {
            name: "state.dir".to_owned(),
            status: CheckStatus::Warn,
            detail: format!(
                "state directory `{}` does not exist yet",
                paths.state_dir.display()
            ),
            remedy: Some("Run `rookery init` to create the restricted state directory.".to_owned()),
        });
        return;
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(&paths.state_dir) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                checks.push(DoctorCheck {
                    name: "state.dir".to_owned(),
                    status: CheckStatus::Warn,
                    detail: format!(
                        "state directory `{}` has mode {:04o}; recommended 0700",
                        paths.state_dir.display(),
                        mode
                    ),
                    remedy: Some(format!("Run `chmod 700 {}`.", paths.state_dir.display())),
                });
                return;
            }
        }
    }

    checks.push(DoctorCheck {
        name: "state.dir".to_owned(),
        status: CheckStatus::Ok,
        detail: format!(
            "restricted state directory `{}` ready",
            paths.state_dir.display()
        ),
        remedy: None,
    });
}

async fn inspect_tool(
    name: &str,
    pin: &ToolPin,
    search_path: Option<&std::ffi::OsStr>,
) -> ToolInspection {
    let install_hint = expand_install_hint(pin);
    let Some(resolved) = find_executable(&pin.executable, search_path) else {
        return ToolInspection {
            name: name.to_owned(),
            executable: pin.executable.clone(),
            resolved_path: None,
            required: pin.required,
            pinned_version: pin.version.clone(),
            observed_version: None,
            verified_in_lock: pin.verified,
            state: ToolInstallState::Missing,
            install_hint,
            detail: format!("executable `{}` not found on PATH", pin.executable),
        };
    };

    let resolved_str = resolved.display().to_string();
    let probe = probe_tool_version(&resolved, &pin.version_args).await;
    match probe {
        Ok(raw_output) => {
            let clean = redact(&raw_output).trim().to_owned();
            let observed = extract_semver(&clean);
            let (state, detail) = match (&pin.version, &observed) {
                (Some(expected), Some(actual)) if expected == actual => (
                    ToolInstallState::Satisfied,
                    if pin.verified {
                        format!("found `{resolved_str}` version {actual} (matches pin, verified)")
                    } else {
                        format!(
                            "found `{resolved_str}` version {actual} (matches pin; conformance unverified in lock)"
                        )
                    },
                ),
                (Some(expected), Some(actual)) => (
                    ToolInstallState::VersionMismatch,
                    format!(
                        "found `{resolved_str}` version {actual}, expected pinned {expected}"
                    ),
                ),
                (Some(expected), None) => (
                    ToolInstallState::VersionMismatch,
                    format!(
                        "found `{resolved_str}` (could not parse version from `{}`; expected {expected})",
                        truncate(&clean, 80)
                    ),
                ),
                (None, Some(actual)) => (
                    ToolInstallState::Satisfied,
                    format!("found `{resolved_str}` version {actual}"),
                ),
                (None, None) => (
                    ToolInstallState::Satisfied,
                    format!("found `{resolved_str}` ({})", truncate(&clean, 80)),
                ),
            };
            ToolInspection {
                name: name.to_owned(),
                executable: pin.executable.clone(),
                resolved_path: Some(resolved_str),
                required: pin.required,
                pinned_version: pin.version.clone(),
                observed_version: observed,
                verified_in_lock: pin.verified,
                state,
                install_hint,
                detail,
            }
        }
        Err(reason) => ToolInspection {
            name: name.to_owned(),
            executable: pin.executable.clone(),
            resolved_path: Some(resolved_str),
            required: pin.required,
            pinned_version: pin.version.clone(),
            observed_version: None,
            verified_in_lock: pin.verified,
            state: ToolInstallState::ProbeFailed,
            install_hint,
            detail: reason,
        },
    }
}

fn tool_to_doctor_check(t: &ToolInspection) -> DoctorCheck {
    let check_name = format!("tool.{}", t.name);
    let (status, remedy) = match t.state {
        ToolInstallState::Satisfied => (CheckStatus::Ok, None),
        ToolInstallState::Missing => {
            let status = if t.required {
                CheckStatus::Fail
            } else {
                CheckStatus::Warn
            };
            (status, Some(t.install_hint.clone()))
        }
        ToolInstallState::VersionMismatch | ToolInstallState::ProbeFailed => {
            (CheckStatus::Warn, Some(t.install_hint.clone()))
        }
    };
    DoctorCheck {
        name: check_name,
        status,
        detail: t.detail.clone(),
        remedy,
    }
}

fn expand_install_hint(pin: &ToolPin) -> String {
    if let Some(ver) = &pin.version {
        pin.install.replace("<pinned version>", ver)
    } else {
        pin.install.clone()
    }
}

fn find_executable(exe: &str, search_path: Option<&std::ffi::OsStr>) -> Option<PathBuf> {
    let candidate = Path::new(exe);
    if candidate.components().count() > 1 {
        return is_executable_file(candidate).then(|| candidate.to_path_buf());
    }
    let path_var = search_path
        .map(|s| s.to_os_string())
        .or_else(|| env::var_os("PATH"))?;
    for dir in env::split_paths(&path_var) {
        let full = dir.join(exe);
        if is_executable_file(&full) {
            return Some(full);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

async fn probe_tool_version(exe: &Path, args: &[String]) -> Result<String, String> {
    let mut cmd = Command::new(exe);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let output = timeout(TOOL_PROBE_TIMEOUT, cmd.output())
        .await
        .map_err(|_| {
            format!(
                "probing `{}` timed out after {}s",
                exe.display(),
                TOOL_PROBE_TIMEOUT.as_secs()
            )
        })?
        .map_err(|e| format!("failed to execute `{}`: {e}", exe.display()))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = if stdout.trim().is_empty() {
        stderr.trim().to_owned()
    } else {
        stdout.trim().to_owned()
    };
    if !output.status.success() && combined.is_empty() {
        return Err(format!(
            "`{}` exited with status {}",
            exe.display(),
            output.status
        ));
    }
    Ok(combined)
}

/// Extract the first `MAJOR.MINOR.PATCH` token from a version string.
pub fn extract_semver(text: &str) -> Option<String> {
    SEMVER_RE
        .captures(text)
        .and_then(|caps| caps.get(1).map(|m| m.as_str().to_owned()))
}

fn truncate(s: &str, max_chars: usize) -> String {
    let first_line = s.lines().next().unwrap_or("");
    let mut out: String = first_line.chars().take(max_chars).collect();
    if first_line.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}
