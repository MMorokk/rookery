//! Tests for `rookery init`, `rookery doctor`, `rookery deps plan`, and `rookery deps install`.

use std::ffi::OsString;
use std::path::Path;

use rookery_cli::doctor::{
    extract_semver, inspect_dependencies, load_dependency_lock, run_deps_install, run_doctor,
    ToolInstallState,
};
use rookery_cli::init::run_init;
use rookery_cli::paths::{write_private_file, RookeryPaths};
use rookery_core::api::operator::{CheckStatus, DoctorCheck, DoctorReport};
use rookery_core::config::{MachineConfig, WorkspaceManifest};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn make_paths(tmp: &TempDir) -> RookeryPaths {
    RookeryPaths {
        config_dir: tmp.path().join("config"),
        state_dir: tmp.path().join("state"),
        workspace_dir: tmp.path().join("workspace"),
    }
}

#[cfg(unix)]
fn write_fake_tool(bin_dir: &Path, name: &str, output: &str) {
    use std::os::unix::fs::PermissionsExt;
    let p = bin_dir.join(name);
    let script = format!("#!/bin/sh\necho '{}'\n", output.replace('\'', "'\\''"));
    std::fs::write(&p, script).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn init_is_idempotent_and_creates_valid_configs() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);

    let first = run_init(&paths, false).unwrap();
    assert!(!first.created.is_empty());
    assert!(first.skipped.is_empty());

    // Generated workspace.toml, swarms/*.toml, and machine.toml must pass core validators.
    let ws_text = std::fs::read_to_string(paths.workspace_manifest()).unwrap();
    let mut ws = WorkspaceManifest::from_toml_str(&ws_text, "workspace.toml").unwrap();
    for preset in [
        "adaptive.toml",
        "cybersecurity.toml",
        "feature.toml",
        "hybrid.toml",
        "local-only.toml",
    ] {
        let ptext =
            std::fs::read_to_string(paths.workspace_dir.join("swarms").join(preset)).unwrap();
        let parsed = WorkspaceManifest::from_toml_str(&ptext, preset).unwrap();
        ws.merge_preset(parsed, preset).unwrap();
    }
    let m_text = std::fs::read_to_string(paths.machine_config()).unwrap();
    MachineConfig::from_toml_str(&m_text, "machine.toml").unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(paths.machine_config())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "machine.toml must be created with 0600");
        let smode = std::fs::metadata(&paths.state_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(smode, 0o700, "state dir must be created with 0700");
    }

    // Re-running init preserves existing files without modifying them.
    let marker = "# custom operator note\n";
    let custom_ws = format!("{marker}{ws_text}");
    std::fs::write(paths.workspace_manifest(), &custom_ws).unwrap();

    let second = run_init(&paths, false).unwrap();
    assert!(second.created.is_empty());
    assert_eq!(second.skipped.len(), first.created.len());
    assert_eq!(
        std::fs::read_to_string(paths.workspace_manifest()).unwrap(),
        custom_ws
    );

    // `--force` overwrites starter files.
    let forced = run_init(&paths, true).unwrap();
    assert_eq!(forced.created.len(), first.created.len());
    assert!(forced.skipped.is_empty());
}

#[test]
fn extract_semver_parses_real_cli_formats() {
    assert_eq!(
        extract_semver("codex-cli 0.174.0").as_deref(),
        Some("0.174.0")
    );
    assert_eq!(extract_semver("opencode v2.5.0").as_deref(), Some("2.5.0"));
    assert_eq!(
        extract_semver("git version 2.56.1").as_deref(),
        Some("2.56.1")
    );
    assert_eq!(extract_semver("1.5.21").as_deref(), Some("1.5.21"));
    assert_eq!(extract_semver("no version here"), None);
}

#[cfg(unix)]
#[tokio::test]
async fn deps_plan_and_install_reflect_pinned_and_mismatched_tools() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    run_init(&paths, false).unwrap();

    let bin = tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    write_fake_tool(&bin, "claude", "2.1.337 (Claude Code)");
    write_fake_tool(&bin, "codex", "codex-cli 0.174.0");
    write_fake_tool(&bin, "agy", "1.5.21");
    write_fake_tool(&bin, "qwen", "0.28.7");
    write_fake_tool(&bin, "git", "git version 2.50.0"); // intentional mismatch vs 2.56.1
                                                        // opencode, ollama, podman, tmux intentionally absent (all optional).

    let search = OsString::from(bin.as_os_str());
    let (source, lock) = load_dependency_lock(&paths, None).unwrap();
    let plan = inspect_dependencies(source, &lock, Some(&search)).await;

    assert_eq!(plan.required_missing, 0);
    assert_eq!(plan.optional_missing, 4);
    assert_eq!(plan.version_mismatches, 1);

    let codex = plan.tools.iter().find(|t| t.name == "codex").unwrap();
    assert_eq!(codex.state, ToolInstallState::Satisfied);
    assert_eq!(codex.observed_version.as_deref(), Some("0.174.0"));
    assert!(codex.install_hint.contains("0.174.0"));
    assert!(!codex.install_hint.contains("<pinned version>"));

    let git = plan.tools.iter().find(|t| t.name == "git").unwrap();
    assert_eq!(git.state, ToolInstallState::VersionMismatch);
    assert_eq!(git.observed_version.as_deref(), Some("2.50.0"));

    // `deps install` reports git as a required action needing update.
    let install = run_deps_install(&paths, None, None, false, Some(&search))
        .await
        .unwrap();
    assert!(install.satisfied.contains(&"codex".to_owned()));
    assert!(install.missing_required.contains(&"git".to_owned()));
    assert!(install.actions.iter().any(|a| a.tool == "git"));
}

#[cfg(unix)]
#[tokio::test]
async fn doctor_detects_missing_required_tool_and_merges_daemon_checks() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    run_init(&paths, false).unwrap();

    // 1. Empty PATH -> required tools fail doctor.
    let empty_bin = tmp.path().join("empty-bin");
    std::fs::create_dir_all(&empty_bin).unwrap();
    let report = run_doctor(&paths, None, None, Some(empty_bin.as_os_str())).await;
    assert!(!report.passed());
    assert!(report
        .checks
        .iter()
        .any(|c| c.name == "tool.git" && c.status == CheckStatus::Fail));

    // 2. All required tools present + running loopback daemon -> merges `/v1/doctor`.
    let bin = tmp.path().join("full-bin");
    std::fs::create_dir_all(&bin).unwrap();
    write_fake_tool(&bin, "claude", "2.1.337");
    write_fake_tool(&bin, "codex", "codex-cli 0.174.0");
    write_fake_tool(&bin, "agy", "1.5.21");
    write_fake_tool(&bin, "qwen", "0.28.7");
    write_fake_tool(&bin, "git", "git version 2.56.1");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "doctor-test-token-1234567890";
    std::fs::write(paths.daemon_addr_file(), addr.to_string()).unwrap();
    write_private_file(&paths.operator_token_file(), token.as_bytes()).unwrap();

    let server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let body = serde_json::to_string(&DoctorReport {
                checks: vec![DoctorCheck {
                    name: "daemon.sqlite".into(),
                    status: CheckStatus::Ok,
                    detail: "WAL lock healthy".into(),
                    remedy: None,
                }],
            })
            .unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    let report = run_doctor(&paths, None, None, Some(bin.as_os_str())).await;
    let _ = server.await;
    assert!(report.passed(), "expected doctor to pass: {report:?}");
    assert!(report
        .checks
        .iter()
        .any(|c| c.name == "daemon.reachable" && c.status == CheckStatus::Ok));
    assert!(report
        .checks
        .iter()
        .any(|c| c.name == "daemon.sqlite" && c.status == CheckStatus::Ok));
}
