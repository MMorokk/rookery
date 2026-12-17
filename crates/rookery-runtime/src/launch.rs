use super::*;
use rookery_core::config::OciEngine;
use tokio::process::Command;

pub(super) struct Launch {
    pub cmd: Command,
    pub id: ProcessId,
    pub instance: Option<String>,
}

fn engine(cfg: &RuntimeConfig) -> Result<&'static str> {
    Ok(match cfg.engine.ok_or_else(isolation)? {
        OciEngine::Docker => "docker",
        OciEngine::Podman => "podman",
    })
}
pub(super) fn validate(cfg: &RuntimeConfig, r: &WorkspaceRequest) -> Result<()> {
    if !cfg!(target_os = "linux") {
        return Err(RuntimeError::new(
            Unsupported,
            "process identity requires Linux procfs",
        ));
    }
    if cfg.kind != RuntimeKind::Native && r.isolation != CheckoutIsolation::Clone {
        return Err(isolation());
    }
    match cfg.kind {
        RuntimeKind::Native if cfg.attended && !r.read_only => Ok(()),
        RuntimeKind::Oci => {
            engine(cfg)?;
            let image = cfg.image.as_deref().ok_or_else(isolation)?;
            if image.is_empty() || image.starts_with('-') || image.chars().any(char::is_whitespace)
            {
                return Err(isolation());
            }
            Ok(())
        }
        RuntimeKind::Vm
            if cfg
                .launcher
                .as_deref()
                .is_some_and(|p| p.is_absolute() && p.is_file()) =>
        {
            Ok(())
        }
        _ => Err(isolation()),
    }
}
fn path(p: &Path) -> Result<&str> {
    p.to_str().ok_or_else(isolation)
}
fn safe_key(k: &str) -> bool {
    !k.is_empty()
        && k.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && ![
            "LD_",
            "DYLD_",
            "GIT_",
            "DOCKER_",
            "CONTAINER_",
            "SSH_",
            "ROOKERY_OPERATOR",
            "BASH_",
        ]
        .iter()
        .any(|prefix| k.starts_with(prefix))
        && !matches!(
            k,
            "PATH"
                | "ENV"
                | "PYTHONPATH"
                | "NODE_OPTIONS"
                | "SHELLOPTS"
                | "XDG_RUNTIME_DIR"
                | "KUBECONFIG"
        )
}
fn cli(cfg: &RuntimeConfig) -> Result<Command> {
    let mut c = match cfg.kind {
        RuntimeKind::Oci => Command::new(engine(cfg)?),
        RuntimeKind::Vm => Command::new(cfg.launcher.as_ref().ok_or_else(isolation)?),
        _ => return Err(isolation()),
    };
    c.env_clear();
    // Host-only settings required by rootless engines. Never --env these.
    for key in ["PATH", "HOME", "XDG_RUNTIME_DIR"] {
        if let Some(value) = std::env::var_os(key) {
            c.env(key, value);
        }
    }
    Ok(c)
}
pub(super) async fn prepare(
    w: &Workspace,
    cfg: &RuntimeConfig,
    spec: CommandSpec,
    network: Option<&RuntimeLabel>,
) -> Result<Launch> {
    let cwd = fs::canonicalize(w.root.join(spec.cwd)).await.map_err(io)?;
    let relative = cwd.strip_prefix(&w.root).map_err(|_| isolation())?;
    if !spec.program.is_absolute() {
        return Err(isolation());
    }
    let id = ProcessId::new();
    let mut env = BTreeMap::new();
    for k in &cfg.env_allowlist {
        if safe_key(k)
            && ![
                "TOKEN",
                "SECRET",
                "PASSWORD",
                "KEY",
                "AUTH",
                "COOKIE",
                "CREDENTIAL",
            ]
            .iter()
            .any(|part| k.to_ascii_uppercase().contains(part))
        {
            if let Ok(v) = std::env::var(k) {
                env.insert(k.clone(), v);
            }
        }
    }
    for (k, v) in spec.env {
        if !safe_key(&k) {
            return Err(isolation());
        }
        env.insert(k, v);
    }
    let native = cfg.kind == RuntimeKind::Native;
    let home = if native {
        path(&w.config_dir)?
    } else {
        "/worker"
    };
    let temp = if native { path(&w.temp_dir)? } else { "/tmp" };
    for k in [
        "HOME",
        "USERPROFILE",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "CLOUDSDK_CONFIG",
        "QWEN_HOME",
    ] {
        env.insert(k.into(), home.into());
    }
    for k in ["TMP", "TEMP", "TMPDIR"] {
        env.insert(k.into(), temp.into());
    }
    if native {
        let mut cmd = Command::new(spec.program);
        cmd.env_clear();
        if cfg.env_allowlist.iter().any(|key| key == "PATH") {
            cmd.env("PATH", std::env::var_os("PATH").unwrap_or_default());
        }
        cmd.envs(env).current_dir(cwd).args(spec.args);
        return Ok(Launch {
            cmd,
            id,
            instance: None,
        });
    }
    let broker = w.root.with_file_name("broker.sock");
    env.insert("ROOKERY_BROKER_SOCKET".into(), "/run/rookery.sock".into());
    let instance = format!("{}:{id}", w.runtime);
    let mut cmd = cli(cfg)?;
    let inner = Path::new("/workspace").join(relative);
    let name = id.to_string();
    match cfg.kind {
        RuntimeKind::Oci => {
            cmd.args([
                "run",
                "--rm",
                "--interactive",
                "--pull=never",
                "--read-only",
                &format!("--network={}", network.map_or("none", RuntimeLabel::as_str)),
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=256",
                "--name",
                &name,
                "--workdir",
            ])
            .arg(inner);
            for (host, guest, ro) in [
                (&broker, "/run/rookery.sock", true),
                (&w.root, "/workspace", w.read_only),
                (&w.config_dir, "/worker", false),
                (&w.temp_dir, "/tmp", false),
            ] {
                let source = path(host)?;
                if source.contains([',', '"', '\n']) {
                    return Err(isolation());
                }
                let mode = if ro { ",readonly" } else { "" };
                cmd.arg("--mount")
                    .arg(format!("type=bind,src={source},dst={guest}{mode}"));
            }
            cmd.arg("--entrypoint").arg(&spec.program);
        }
        RuntimeKind::Vm => {
            cmd.args(["run", "--name", &name, "--workspace"])
                .arg(&w.root)
                .arg("--broker")
                .arg(&broker)
                .arg("--config")
                .arg(&w.config_dir)
                .arg("--temp")
                .arg(&w.temp_dir)
                .arg("--workdir")
                .arg(inner);
            if w.read_only {
                cmd.arg("--read-only");
            }
        }
        _ => return Err(isolation()),
    }
    for (k, v) in env {
        // Keep host engine lookup paths intact. Only runtime-owned guest
        // directory constants may be passed as plain --env assignments.
        if k == "HOME"
            || (cfg.kind == RuntimeKind::Oci
                && matches!(
                    k.as_str(),
                    "XDG_CONFIG_HOME"
                        | "XDG_CACHE_HOME"
                        | "XDG_DATA_HOME"
                        | "XDG_STATE_HOME"
                        | "TMPDIR"
                        | "TMP"
                        | "TEMP"
                ))
        {
            cmd.arg("--env").arg(format!("{k}={v}"));
        } else {
            cmd.arg("--env").arg(&k).env(k, v);
        }
    }
    if cfg.kind == RuntimeKind::Oci {
        cmd.arg(cfg.image.as_ref().ok_or_else(isolation)?);
    } else {
        cmd.arg("--").arg(spec.program);
    }
    cmd.args(spec.args);
    Ok(Launch {
        cmd,
        id,
        instance: Some(instance),
    })
}

pub(super) async fn instance_alive(
    manager: &Manager,
    identity: &ProcessIdentity,
    signal: Option<&str>,
) -> Result<bool> {
    let (label, name) = identity
        .instance_id
        .as_deref()
        .and_then(|x| x.split_once(':'))
        .ok_or_else(isolation)?;
    let label = RuntimeLabel::new(label).map_err(|_| isolation())?;
    let cfg = manager.configs.get(&label).ok_or_else(isolation)?;
    if cfg.kind != identity.kind || name.parse::<ProcessId>().is_err() {
        return Err(isolation());
    }
    let mut cmd = cli(cfg)?;
    match (cfg.kind, signal) {
        (RuntimeKind::Oci, Some(sig)) => {
            cmd.args(["kill", "--signal", sig, name]);
        }
        (RuntimeKind::Oci, None) => {
            cmd.args([
                "ps",
                "--filter",
                &format!("name={name}"),
                "--format",
                "{{.Names}}",
            ]);
        }
        (RuntimeKind::Vm, Some(sig)) => {
            cmd.args(["signal", name, sig]);
        }
        (RuntimeKind::Vm, None) => {
            cmd.args(["status", name]);
        }
        _ => return Err(isolation()),
    }
    let out = tokio::time::timeout(Duration::from_secs(10), cmd.kill_on_drop(true).output())
        .await
        .map_err(|_| RuntimeError::new(Timeout, "launcher timed out"))?
        .map_err(io)?;
    if cfg.kind == RuntimeKind::Vm && signal.is_none() && out.status.code() == Some(3) {
        return Ok(false);
    }
    if !out.status.success() {
        return Err(isolation());
    }
    Ok(cfg.kind == RuntimeKind::Vm
        || signal.is_some()
        || String::from_utf8_lossy(&out.stdout)
            .lines()
            .any(|s| s == name))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use rookery_core::ids::{RunId, WorkerId};
    #[tokio::test]
    async fn oci_only_mounts_the_assigned_slot() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("repo");
        fs::create_dir(&root).await.unwrap();
        let w = Workspace {
            id: WorkspaceId::new(),
            worker_id: WorkerId::new(),
            run_id: RunId::new(),
            kind: RuntimeKind::Oci,
            runtime: RuntimeLabel::new("x").unwrap(),
            root,
            branch: None,
            base_commit: CommitSha::new("a".repeat(40)).unwrap(),
            temp_dir: dir.path().join("tmp"),
            config_dir: dir.path().join("config"),
            read_only: true,
            created_at: Timestamp::now_utc(),
        };
        for engine in [OciEngine::Docker, OciEngine::Podman] {
            let config = RuntimeConfig {
                kind: w.kind,
                engine: Some(engine),
                launcher: None,
                image: Some("trusted:fixture".into()),
                attended: false,
                env_allowlist: vec![],
            };
            let spec = CommandSpec {
                program: "/bin/test".into(),
                cwd: ".".into(),
                args: vec!["argument with spaces".into()],
                env: BTreeMap::from([("PRIVATE".into(), "hidden-value".into())]),
            };
            let network = RuntimeLabel::new("rookery-local").unwrap();
            let private = prepare(&w, &config, spec.clone(), Some(&network))
                .await
                .unwrap();
            assert!(private
                .cmd
                .as_std()
                .get_args()
                .any(|a| a == "--network=rookery-local"));
            let launch = prepare(&w, &config, spec, None).await.unwrap();
            let args = launch
                .cmd
                .as_std()
                .get_args()
                .map(|x| x.to_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(args.iter().filter(|x| **x == "--mount").count(), 4);
            assert!(args.contains(&"--network=none"));
            assert!(args.iter().any(|a| a.ends_with("dst=/workspace,readonly")));
            assert!(args.iter().all(|a| !a.contains("hidden-value")
                && !a.contains("docker.sock")
                && !a.contains("podman.sock")));
            assert_eq!(args.last(), Some(&"argument with spaces"));
        }
    }
}
