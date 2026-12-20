//! Local daemon lifecycle and the default on-demand starter.
use std::{
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
    process::Stdio,
    time::Duration,
};

use rookery_core::config::{MachineConfig, WorkspaceManifest};
use rookery_server::{DaemonOptions, DaemonState};
use tokio::process::Command;

use crate::{
    client::{DaemonConnection, DaemonStarter},
    error::{CliError, CliResult},
    paths::{ensure_private_dir, RookeryPaths},
};

#[derive(Debug, Default, Clone, Copy)]
pub struct LocalDaemonStarter;

impl DaemonStarter for LocalDaemonStarter {
    fn start(&self, paths: &RookeryPaths) -> CliResult<DaemonConnection> {
        ensure_private_dir(&paths.state_dir).map_err(|e| {
            CliError::Failure(format!("cannot prepare daemon state directory: {e}"))
        })?;
        let exe = std::env::current_exe()
            .map_err(|e| CliError::Failure(format!("cannot locate rookery executable: {e}")))?;
        load_machine(paths)?;
        load_manifest(paths)?;
        let mut cmd = Command::new(exe);
        cmd.arg("--config-dir")
            .arg(&paths.config_dir)
            .arg("--state-dir")
            .arg(&paths.state_dir)
            .arg("--workspace-dir")
            .arg(&paths.workspace_dir)
            .arg("daemon")
            .arg("start")
            .arg("--foreground")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.as_std_mut().process_group(0);
        }
        cmd.spawn()
            .map_err(|e| CliError::DaemonUnavailable(format!("cannot start local daemon: {e}")))?;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(conn) = DaemonConnection::discover(paths, None) {
                if health_check(&conn.base_url) {
                    return Ok(conn);
                }
            }
            if std::time::Instant::now() >= deadline {
                return Err(CliError::DaemonUnavailable(
                    "daemon did not become ready within 15 seconds".into(),
                ));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn health_check(base: &url::Url) -> bool {
    let Some(host) = base.host_str() else {
        return false;
    };
    let ip = if host.eq_ignore_ascii_case("localhost") {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else if let Ok(ip) = host.parse::<IpAddr>() {
        ip
    } else {
        return false;
    };
    if !ip.is_loopback() {
        return false;
    }
    let addr = SocketAddr::new(ip, base.port().unwrap_or(80));
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(300)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(300)));
    let _ =
        stream.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let mut bytes = [0u8; 128];
    stream
        .read(&mut bytes)
        .is_ok_and(|n| bytes[..n].windows(3).any(|w| w == b"200"))
}

pub async fn run_foreground(paths: &RookeryPaths) -> CliResult<()> {
    ensure_private_dir(&paths.state_dir)
        .map_err(|e| CliError::Failure(format!("cannot prepare daemon state directory: {e}")))?;
    let machine = load_machine(paths)?;
    let manifest = load_manifest(paths)?;
    let bind = machine.daemon.bind;
    let state_dir = machine
        .daemon
        .state_dir
        .as_ref()
        .unwrap_or(&paths.state_dir)
        .clone();
    let mut options = DaemonOptions::new(state_dir);
    options.machine = machine;
    options.manifest = manifest;
    options.mcp_command = Some(std::env::current_exe().map_err(|e| {
        CliError::Failure(format!(
            "cannot locate rookery executable for worker MCP: {e}"
        ))
    })?);
    let state = DaemonState::open(options)
        .await
        .map_err(|e| CliError::Failure(format!("{e:?}")))?;
    let mut shutdown = state.shutdown_tx.subscribe();
    let worker = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let running = state
        .start_servers(bind, worker)
        .await
        .map_err(|e| CliError::Failure(format!("cannot bind daemon loopback listeners: {e}")))?;
    tracing::info!(address=%running.operator_addr,"rookery daemon ready");
    tokio::select! {
        result = tokio::signal::ctrl_c() => result.map_err(|e| CliError::Failure(format!("daemon signal handler failed: {e}")))?,
        _ = shutdown.recv() => {},
    }
    running.shutdown().await;
    Ok(())
}

fn load_machine(paths: &RookeryPaths) -> CliResult<MachineConfig> {
    let text = std::fs::read_to_string(paths.machine_config()).map_err(|e| {
        CliError::Config(format!(
            "cannot read trusted machine config (run rookery init first): {e}"
        ))
    })?;
    MachineConfig::from_toml_str(&text, "machine.toml").map_err(|e| CliError::Config(e.to_string()))
}
fn load_manifest(paths: &RookeryPaths) -> CliResult<WorkspaceManifest> {
    let text = std::fs::read_to_string(paths.workspace_manifest())
        .map_err(|e| CliError::Config(format!("cannot read workspace manifest: {e}")))?;
    let mut manifest = WorkspaceManifest::from_toml_str(&text, "workspace.toml")
        .map_err(|e| CliError::Config(e.to_string()))?;
    let entries = match std::fs::read_dir(paths.workspace_dir.join("swarms")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(manifest),
        Err(e) => return Err(CliError::Config(format!("cannot read team presets: {e}"))),
    };
    let mut files = entries
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    files.sort();
    for file in files
        .iter()
        .filter(|p| p.extension().is_some_and(|ext| ext == "toml"))
    {
        let name = file.display().to_string();
        let preset = WorkspaceManifest::from_toml_str(&std::fs::read_to_string(file)?, &name)
            .map_err(|e| CliError::Config(e.to_string()))?;
        manifest
            .merge_preset(preset, &name)
            .map_err(|e| CliError::Config(e.to_string()))?;
    }
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::OperatorClient;
    use rookery_core::api::operator::{DaemonStopRequest, StopMode};
    use tempfile::tempdir;
    #[test]
    fn embedded_defaults_parse() {
        let m = MachineConfig::from_toml_str(
            include_str!("../../../config/machine.example.toml"),
            "machine.example.toml",
        )
        .unwrap();
        let w = WorkspaceManifest::from_toml_str(
            include_str!("../../../config/workspace.example.toml"),
            "workspace.example.toml",
        )
        .unwrap();
        assert!(m.daemon.bind.ip().is_loopback());
        assert!(!w.projects.is_empty());
    }

    #[tokio::test]
    async fn foreground_daemon_status_and_stop_use_explicit_state_dir() {
        let root = tempdir().unwrap();
        let paths = RookeryPaths::resolve(
            Some(root.path().join("config")),
            Some(root.path().join("state")),
            Some(root.path().join("workspace")),
        );
        crate::init::run_init(&paths, false).unwrap();
        let manifest = load_manifest(&paths).unwrap();
        assert!(manifest.teams.keys().any(|name| name.as_str() == "feature"));
        let client_session = async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let conn = loop {
                if let Ok(conn) = DaemonConnection::discover(&paths, None) {
                    break conn;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "daemon did not start"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let client = OperatorClient::new(conn).unwrap();
            client.daemon_status().await.unwrap();
            client
                .daemon_stop(&DaemonStopRequest {
                    mode: StopMode::Checkpoint,
                })
                .await
                .unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(run_foreground(&paths), client_session)
        })
        .await
        .expect("daemon stop should terminate foreground server");
        result.unwrap();
    }
}
