#![cfg(target_os = "linux")]
use rookery_core::{
    config::{RuntimeConfig, RuntimeKind},
    ids::{CommitSha, RunId, RuntimeLabel, WorkerId},
    traits::runtime::*,
};
use rookery_runtime::{diagnostics, Manager};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::io::AsyncReadExt;

fn git(root: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git failed for {args:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}
async fn fixture() -> (tempfile::TempDir, Arc<Manager>, WorkspaceRequest) {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path().join("repo with spaces");
    fs::create_dir(&repository).unwrap();
    git(&repository, &["init", "-b", "main"]);
    git(&repository, &["config", "user.name", "Pilot"]);
    git(
        &repository,
        &["config", "user.email", "pilot@example.invalid"],
    );
    fs::write(repository.join("a"), "initial\n").unwrap();
    git(&repository, &["add", "a"]);
    git(&repository, &["commit", "-m", "fixture"]);
    let base_commit = CommitSha::new(git(&repository, &["rev-parse", "HEAD"])).unwrap();
    let runtime = RuntimeLabel::new("pilot").unwrap();
    let cfg = RuntimeConfig {
        kind: RuntimeKind::Native,
        attended: true,
        engine: None,
        image: None,
        launcher: None,
        env_allowlist: vec![],
    };
    let manager = Manager::new(
        &temp.path().join("slots"),
        BTreeMap::from([(runtime.clone(), cfg)]),
    )
    .await
    .unwrap();
    let req = WorkspaceRequest {
        run_id: RunId::new(),
        worker_id: WorkerId::new(),
        runtime,
        repository,
        base_commit,
        branch: Some("task/a".into()),
        isolation: CheckoutIsolation::Worktree,
        read_only: false,
    };
    (temp, Arc::new(manager), req)
}
fn python(script: &str) -> CommandSpec {
    let program = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|p| p.join("python3"))
        .find(|p| p.is_file())
        .unwrap();
    CommandSpec {
        program,
        args: vec!["-c".into(), script.into()],
        env: BTreeMap::new(),
        cwd: PathBuf::from("."),
    }
}
#[tokio::test]
async fn reviewed_tips_only() {
    let (_temp, manager, mut req) = fixture().await;
    let repo = req.repository.clone();
    let mut invalid = req.clone();
    invalid.branch = Some("--orphan".into());
    assert!(manager.provision(invalid).await.is_err());
    let a = manager.provision(req.clone()).await.unwrap();
    req.worker_id = WorkerId::new();
    req.branch = Some("task/b".into());
    req.isolation = CheckoutIsolation::Clone;
    let b = manager.provision(req).await.unwrap();
    assert_ne!(a.root, b.root);
    assert_ne!(a.config_dir, b.config_dir);
    assert_ne!(a.temp_dir, b.temp_dir);
    assert!(b.root.join(".git").is_dir());
    for (w, name) in [(&a, "writer"), (&b, "tests")] {
        fs::write(w.root.join(name), "ok").unwrap();
        git(&w.root, &["add", name]);
        git(&w.root, &["commit", "-m", name]);
        let sha = CommitSha::new(git(&w.root, &["rev-parse", "HEAD"])).unwrap();
        assert!(manager
            .cleanup(w, CleanupMode::PreserveThenRemove)
            .await
            .is_err());
        assert!(manager.integrate(w, &repo, &w.base_commit).await.is_err());
        let merged = manager.integrate(w, &repo, &sha).await.unwrap();
        assert_eq!(merged.as_str(), git(&repo, &["rev-parse", "HEAD"]));
        manager
            .cleanup(w, CleanupMode::RefuseIfUnpreserved)
            .await
            .unwrap();
        assert!(!w.root.exists());
    }
    assert!(repo.join("writer").is_file() && repo.join("tests").is_file());
}
#[tokio::test]
async fn preserves_dirty_checkout_and_blocks_forgery() {
    let (_t, m, r) = fixture().await;
    let w = m.provision(r.clone()).await.unwrap();
    let mut fake = w.clone();
    fake.root = r.repository;
    assert!(m
        .cleanup(&fake, CleanupMode::PreserveThenRemove)
        .await
        .is_err());
    fs::write(w.root.join("a"), "edited\n").unwrap();
    fs::write(w.root.join("new"), "added\n").unwrap();
    let cp = m.checkpoint(&w).await.unwrap();
    let patch = fs::read_to_string(cp.patch_path.unwrap()).unwrap();
    assert!(
        patch.contains("+edited") && patch.contains("+added"),
        "{patch}"
    );
    assert!(m
        .cleanup(&w, CleanupMode::PreserveThenRemove)
        .await
        .is_err());
    fs::remove_file(w.root.join("new")).unwrap();
    assert!(m
        .cleanup(&w, CleanupMode::RefuseIfUnpreserved)
        .await
        .is_err());
    let report = m
        .cleanup(&w, CleanupMode::PreserveThenRemove)
        .await
        .unwrap();
    assert!(report.removed);
    assert!(fs::read_to_string(report.preserved_patch.unwrap())
        .unwrap()
        .contains("+edited"));
}
#[tokio::test]
async fn scoped_launch_and_replacement() {
    let (_t, m, r) = fixture().await;
    let w = m.provision(r).await.unwrap();
    let launcher = BoundLauncher::new(m.clone(), w.clone());
    let mut invalid = python("");
    invalid.cwd = w.temp_dir.clone();
    assert!(launcher.spawn(invalid).await.is_err());
    let mut spec = python(
        r#"import os,sys
print(os.environ["HOME"])
print(os.environ["CODEX_HOME"])
print(os.getenv("CARGO_BUILD_JOBS","absent"))
print(sys.argv[1])
print(os.environ["CANARY"], file=sys.stderr)"#,
    );
    spec.args.push("a b $HOME ; 世界".into());
    spec.env.insert("HOME".into(), "/invalid".into());
    spec.env
        .insert("CANARY".into(), "sk-fictionalfixtureonly".into());
    let mut p = launcher.spawn(spec).await.unwrap();
    let mut stdout = String::new();
    p.stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .await
        .unwrap();
    let expected = w.config_dir.display();
    assert_eq!(
        stdout,
        format!("{expected}\n{expected}\nabsent\na b $HOME ; 世界\n")
    );
    let stderr = diagnostics(p.stderr.take().unwrap(), 1024).await.unwrap();
    assert!(!stderr.contains("fictional"));
    assert_eq!(launcher.wait(p.id).await.unwrap().code, Some(0));
    let (a, b) = tokio::join!(
        m.restart(&w, p.id, 1, python("")),
        m.restart(&w, p.id, 1, python(""))
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let (_, next) = a.or(b).unwrap();
    launcher.wait(next.id).await.unwrap();
    assert!(m.restart(&w, next.id, 1, python("")).await.is_err());
}
#[tokio::test]
async fn group_kill_is_concurrent_with_wait() {
    let (_t, m, r) = fixture().await;
    let w = m.provision(r).await.unwrap();
    let launcher = BoundLauncher::new(m.clone(), w);
    let mut p = launcher
        .spawn(python(
            r#"import os, signal, time
signal.signal(signal.SIGTERM,signal.SIG_IGN)
if os.fork()==0:
    print("ready",flush=True)
time.sleep(30)"#,
        ))
        .await
        .unwrap();
    p.stdout
        .take()
        .unwrap()
        .read_exact(&mut [0; 6])
        .await
        .unwrap();
    assert_eq!(
        m.reconcile(&p.identity).await.unwrap(),
        ProcessLiveness::Alive
    );
    let mut stale = p.identity.clone();
    stale.start_marker = None;
    assert_eq!(
        m.reconcile(&stale).await.unwrap(),
        ProcessLiveness::Mismatch
    );
    let (exit, report) = tokio::join!(
        launcher.wait(p.id),
        launcher.terminate(p.id, Duration::from_millis(30))
    );
    let report = report.unwrap();
    assert!(report.forced && report.tree_gone);
    assert_eq!(exit.unwrap().signal, Some(9));
    assert_eq!(
        m.reconcile(&p.identity).await.unwrap(),
        ProcessLiveness::Gone
    );
}

#[tokio::test]
async fn vm_launcher_needs_scoped_broker_and_independent_checkout() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, _native, mut request) = fixture().await;
    let launcher = temp.path().join("fixture-launcher");
    let script = r#"import sys, os, stat
args=sys.argv[1:]
if args[0]=="status":
    sys.exit(3)
assert args[0]=="run"
assert "--read-only" in args
assert stat.S_ISSOCK(os.stat(args[args.index("--broker")+1]).st_mode)
assert args[args.index("--workdir")+1].rstrip("/")=="/workspace"
assert args[-3:]==["--","/bin/executable","one argument with spaces"]
assert os.environ["ROOKERY_BROKER_SOCKET"]=="/run/rookery.sock"
assert os.environ["CODEX_HOME"]=="/worker"
print("ok")
"#;
    fs::write(
        &launcher,
        format!("#!{}\n{script}", python("").program.display()),
    )
    .unwrap();
    fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
    let cfg = RuntimeConfig {
        kind: RuntimeKind::Vm,
        attended: false,
        launcher: Some(launcher),
        image: None,
        engine: None,
        env_allowlist: vec![],
    };
    let m = Arc::new(
        Manager::new(
            &temp.path().join("vm"),
            BTreeMap::from([(request.runtime.clone(), cfg)]),
        )
        .await
        .unwrap(),
    );
    assert!(m.provision(request.clone()).await.is_err());
    request.isolation = CheckoutIsolation::Clone;
    request.read_only = true;
    request.branch = None;
    let w = m.provision(request).await.unwrap();
    let worker = BoundLauncher::new(m.clone(), w.clone());
    let command = CommandSpec {
        program: "/bin/executable".into(),
        args: vec!["one argument with spaces".into()],
        cwd: ".".into(),
        env: Default::default(),
    };
    assert!(worker.spawn(command.clone()).await.is_err());
    let broker = m.bind_broker(&w).await.unwrap();
    let mut p = worker.spawn(command.clone()).await.unwrap();
    assert_eq!(worker.wait(p.id).await.unwrap().code, Some(0));
    assert_eq!(
        diagnostics(p.stdout.take().unwrap(), 128).await.unwrap(),
        "ok\n"
    );
    assert_eq!(
        m.reconcile(&p.identity).await.unwrap(),
        ProcessLiveness::Gone
    );
    drop(broker);
    assert!(worker.spawn(command).await.is_err());
}

#[tokio::test]
async fn dead_leader_with_surviving_child_is_not_a_clean_exit() {
    let (_t, m, r) = fixture().await;
    let w = m.provision(r).await.unwrap();
    let launcher = BoundLauncher::new(m.clone(), w);
    let p = launcher
        .spawn(python("import os,time\nif os.fork()==0: time.sleep(30)"))
        .await
        .unwrap();
    assert_eq!(launcher.wait(p.id).await.unwrap().code, Some(0));
    assert_eq!(
        m.reconcile(&p.identity).await.unwrap(),
        ProcessLiveness::Mismatch
    );
    assert!(launcher.spawn(python("")).await.is_err());
    assert!(
        launcher
            .terminate(p.id, Duration::from_secs(1))
            .await
            .unwrap()
            .tree_gone
    );
}

#[tokio::test]
async fn rejects_sensitive_patch_and_tampered_clone_metadata() {
    let (_t, m, mut r) = fixture().await;
    r.isolation = CheckoutIsolation::Clone;
    let w = m.provision(r).await.unwrap();
    fs::write(w.root.join("a"), "password=synthetic-fixture\n").unwrap();
    assert!(m.checkpoint(&w).await.is_err());
    assert!(m
        .cleanup(&w, CleanupMode::PreserveThenRemove)
        .await
        .is_err());
    assert!(w.root.join("a").exists());
    fs::write(w.root.join(".git/config"), "[core]\n\tbare = true\n").unwrap();
    assert_eq!(
        m.checkpoint(&w).await.unwrap_err().kind,
        RuntimeErrorKind::Isolation
    );
}

#[tokio::test]
async fn named_networks_cannot_select_engine_modes_or_inject_flags() {
    let temp = tempfile::tempdir().unwrap();
    let label = RuntimeLabel::new("worker").unwrap();
    let config = RuntimeConfig {
        kind: RuntimeKind::Oci,
        attended: false,
        launcher: None,
        image: Some("fixture".into()),
        engine: Some(rookery_core::config::OciEngine::Docker),
        env_allowlist: vec![],
    };
    for network in [
        "host",
        "container:peer",
        "pod:peer",
        "bridge",
        "pasta",
        "--privileged",
        "rookery-local,host",
        "rookery-local:ip=127.0.0.1",
        "rookery-public --mount",
    ] {
        let m = Manager::new(
            temp.path(),
            BTreeMap::from([(label.clone(), config.clone())]),
        )
        .await
        .unwrap();
        assert!(m.with_oci_network(label.clone(), network).is_err());
    }
}
