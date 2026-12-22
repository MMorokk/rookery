#![cfg(target_os = "linux")]
use rookery_core::{
    config::{RuntimeConfig, RuntimeKind},
    ids::{CommitSha, RunId, RuntimeLabel, TaskId, WorkerId},
    traits::runtime::*,
};
use rookery_runtime::Manager;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{symlink, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

fn git(root: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=t@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git failed for {args:?}");
    String::from_utf8(out.stdout).unwrap()
}

struct Fx {
    _temp: tempfile::TempDir,
    manager: Arc<Manager>,
    req: WorkspaceRequest,
}

async fn fixture() -> Fx {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path().join("repo");
    fs::create_dir(&repository).unwrap();
    git(&repository, &["init", "-b", "main"]);
    for (name, body) in [
        ("a", "initial\n"),
        ("stage.txt", "one\n"),
        ("both.txt", "x\n"),
        ("gone_staged", "bye\n"),
        ("gone_unstaged", "bye\n"),
        ("tool.sh", "#!/bin/sh\n"),
    ] {
        fs::write(repository.join(name), body).unwrap();
    }
    fs::write(repository.join("bin.dat"), [0u8, 1, 2, 255, 0, 7]).unwrap();
    git(&repository, &["add", "."]);
    git(&repository, &["commit", "-m", "fixture"]);
    let base_commit = CommitSha::new(git(&repository, &["rev-parse", "HEAD"]).trim()).unwrap();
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
    Fx {
        _temp: temp,
        manager: Arc::new(manager),
        req,
    }
}

async fn second_slot(fx: &Fx) -> Workspace {
    let mut req = fx.req.clone();
    req.worker_id = WorkerId::new();
    req.branch = Some("task/b".into());
    fx.manager.provision(req).await.unwrap()
}

fn status(root: &Path) -> String {
    git(root, &["status", "--porcelain=v2", "--untracked-files=all"])
}

fn tree(root: &Path) -> BTreeMap<PathBuf, (String, u32)> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (String, u32)>) {
        for e in fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.file_name().unwrap() == ".git" {
                continue;
            }
            let meta = fs::symlink_metadata(&p).unwrap();
            let rel = p.strip_prefix(base).unwrap().to_owned();
            if meta.is_dir() {
                walk(base, &p, out);
            } else if meta.file_type().is_symlink() {
                let t = fs::read_link(&p).unwrap();
                out.insert(rel, (format!("-> {}", t.display()), 0));
            } else {
                let h = hex::encode(Sha256::digest(fs::read(&p).unwrap()));
                out.insert(rel, (h, meta.permissions().mode() & 0o777));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[tokio::test]
async fn restores_staged_unstaged_binary_deleted_untracked_modes() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    // A commit ahead of base, then every kind of dirt on top of it.
    fs::write(r.join("committed.txt"), "c\n").unwrap();
    git(r, &["add", "committed.txt"]);
    git(r, &["commit", "-m", "worker commit"]);
    fs::write(r.join("stage.txt"), "one\ntwo\n").unwrap();
    git(r, &["add", "stage.txt"]);
    fs::write(r.join("both.txt"), "x\ny\n").unwrap();
    git(r, &["add", "both.txt"]);
    fs::write(r.join("both.txt"), "x\ny\nz\n").unwrap();
    fs::write(r.join("bin.dat"), [9u8, 0, 0, 200, 1, 2, 3, 0]).unwrap();
    git(r, &["rm", "-q", "gone_staged"]);
    fs::remove_file(r.join("gone_unstaged")).unwrap();
    fs::set_permissions(r.join("tool.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::create_dir(r.join("dir")).unwrap();
    fs::write(r.join("dir/new.txt"), "new\n").unwrap();
    fs::write(r.join("run.sh"), "#!/bin/sh\n").unwrap();
    fs::set_permissions(r.join("run.sh"), fs::Permissions::from_mode(0o750)).unwrap();
    fs::write(r.join("new.bin"), [0u8, 255, 254, 0]).unwrap();
    symlink("a", r.join("rel_link")).unwrap();
    // Intent-to-add: tracked in the index with no content staged.
    fs::write(r.join("ita.txt"), "ita\n").unwrap();
    git(r, &["add", "-N", "ita.txt"]);

    let task = TaskId::new();
    let m = fx.manager.capture_checkpoint(&src, task, 4).await.unwrap();
    assert_eq!(m.version, 1);
    assert_eq!(m.task, task);
    assert_eq!(m.generation, 4);
    assert_eq!(m.base, src.base_commit.as_str());
    assert_eq!(m.head, git(r, &["rev-parse", "HEAD"]).trim());
    assert_ne!(m.head, m.base);
    assert!(m.deletions.contains(&PathBuf::from("gone_unstaged")));
    assert!(m
        .untracked
        .iter()
        .any(|f| f.path == Path::new("run.sh") && f.mode == 0o750));
    for p in [&m.staged_patch.path, &m.unstaged_patch.path] {
        let mode = fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{p:?}");
    }
    assert!(m.digest().starts_with("sha256:"));

    let dst = second_slot(&fx).await;
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    assert_eq!(status(&src.root), status(&dst.root));
    assert!(!status(&dst.root).is_empty());
    assert_eq!(tree(&src.root), tree(&dst.root));
    assert_eq!(git(&dst.root, &["rev-parse", "HEAD"]).trim(), m.head);
}

#[tokio::test]
async fn symlink_outside_checkout_not_followed() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let outside = fx._temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("secret.txt"), "TOP-SECRET-CANARY").unwrap();
    symlink(&outside, src.root.join("escape")).unwrap();
    symlink(outside.join("secret.txt"), src.root.join("escape_file")).unwrap();

    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap();
    let entry = m
        .untracked
        .iter()
        .find(|f| f.path == Path::new("escape"))
        .unwrap();
    assert_eq!(entry.symlink_target.as_deref(), Some(outside.as_path()));
    // Nothing from beyond the link was copied into the artifact store.
    let store = m.staged_patch.path.parent().unwrap();
    fn scan(dir: &Path, hits: &mut u32) {
        for e in fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                scan(&p, hits);
            } else if String::from_utf8_lossy(&fs::read(&p).unwrap()).contains("TOP-SECRET") {
                *hits += 1;
            }
        }
    }
    let mut hits = 0;
    scan(store, &mut hits);
    assert_eq!(hits, 0);

    let dst = second_slot(&fx).await;
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    let meta = fs::symlink_metadata(dst.root.join("escape")).unwrap();
    assert!(meta.file_type().is_symlink());
    assert_eq!(fs::read_link(dst.root.join("escape")).unwrap(), outside);
    assert_eq!(status(&src.root), status(&dst.root));
}

#[tokio::test]
async fn corrupt_manifest_blocks_restore_and_preserves_source() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(src.root.join("stage.txt"), "changed\n").unwrap();
    fs::write(src.root.join("fresh.txt"), "fresh\n").unwrap();
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap();
    let before = (status(&src.root), tree(&src.root));
    let dst = second_slot(&fx).await;
    let clean = status(&dst.root);

    // Tampered patch.
    let mut bad = m.clone();
    let patch = fs::read(&m.unstaged_patch.path).unwrap();
    let mut tampered = patch.clone();
    tampered.extend_from_slice(b"\n# tampered\n");
    fs::write(&m.unstaged_patch.path, &tampered).unwrap();
    let err = fx.manager.restore_checkpoint(&dst, &bad).await.unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");
    fs::write(&m.unstaged_patch.path, &patch).unwrap();

    // Manifest claims different content for an untracked file.
    bad.untracked[0].sha256 = "00".repeat(32);
    let err = fx.manager.restore_checkpoint(&dst, &bad).await.unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");

    // Path traversal in an entry is refused, and nothing escapes.
    let mut bad = m.clone();
    bad.untracked[0].path = PathBuf::from("../escaped.txt");
    let err = fx.manager.restore_checkpoint(&dst, &bad).await.unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");
    assert!(!dst.root.parent().unwrap().join("escaped.txt").exists());

    assert_eq!(status(&dst.root), clean, "target untouched");
    assert_eq!((status(&src.root), tree(&src.root)), before);
    // The intact manifest still restores after the failed attempts.
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    assert_eq!(status(&src.root), status(&dst.root));
}

#[tokio::test]
async fn capture_after_silent_exit() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let sh = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|p| p.join("sh"))
        .find(|p| p.is_file())
        .unwrap();
    let p = fx
        .manager
        .spawn(
            &src,
            CommandSpec {
                program: sh,
                args: vec![
                    "-c".into(),
                    "printf 'work\\n' > made.txt; printf 'edited\\n' > a; exit 9".into(),
                ],
                env: BTreeMap::new(),
                cwd: PathBuf::from("."),
            },
        )
        .await
        .unwrap();
    assert_eq!(fx.manager.wait(p.id).await.unwrap().code, Some(9));
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 2)
        .await
        .unwrap();
    assert!(m.untracked.iter().any(|f| f.path == Path::new("made.txt")));
    let dst = second_slot(&fx).await;
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    assert_eq!(
        fs::read_to_string(dst.root.join("made.txt")).unwrap(),
        "work\n"
    );
    assert_eq!(fs::read_to_string(dst.root.join("a")).unwrap(), "edited\n");
    assert_eq!(status(&src.root), status(&dst.root));
}

#[tokio::test]
async fn legacy_checkpoint_preserves_binary_changes() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(src.root.join("bin.dat"), [1u8, 0, 255, 0, 3]).unwrap();
    fs::write(src.root.join("new.bin"), [0u8, 9, 0]).unwrap();
    let cp = fx.manager.checkpoint(&src).await.unwrap();
    let patch = fs::read_to_string(cp.patch_path.unwrap()).unwrap();
    assert!(patch.contains("GIT binary patch"), "{patch}");
}

fn git_fails(root: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(["-c", "user.name=F", "-c", "user.email=t@example.invalid"])
        .args(args)
        .output()
        .unwrap();
    assert!(!out.status.success());
}

#[tokio::test]
async fn clone_isolation_restores_commits_ahead_of_base() {
    let fx = fixture().await;
    let mut req = fx.req.clone();
    req.isolation = CheckoutIsolation::Clone;
    let src = fx.manager.provision(req.clone()).await.unwrap();
    fs::write(src.root.join("c1.txt"), "one\n").unwrap();
    git(&src.root, &["add", "c1.txt"]);
    git(&src.root, &["commit", "-m", "c1"]);
    fs::write(src.root.join("c2.txt"), "two\n").unwrap();
    git(&src.root, &["add", "c2.txt"]);
    git(&src.root, &["commit", "-m", "c2"]);
    fs::write(src.root.join("dirty.txt"), "dirty\n").unwrap();
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap();
    assert!(m.commits.is_some());
    req.worker_id = WorkerId::new();
    req.branch = Some("task/b".into());
    let dst = fx.manager.provision(req).await.unwrap();
    // The commits exist only in the source clone, not in the target.
    assert!(!Command::new("git")
        .current_dir(&dst.root)
        .args(["cat-file", "-e", &format!("{}^{{commit}}", m.head)])
        .status()
        .unwrap()
        .success());
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    assert_eq!(git(&dst.root, &["rev-parse", "HEAD"]).trim(), m.head);
    assert_eq!(
        fs::read_to_string(dst.root.join("c2.txt")).unwrap(),
        "two\n"
    );
    assert_eq!(status(&src.root), status(&dst.root));
}

#[tokio::test]
async fn secret_in_workspace_fails_closed_and_leaves_nothing() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(
        src.root.join("notes.txt"),
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty);
    let run_dir = fx
        ._temp
        .path()
        .join("slots/checkpoints")
        .join(src.run_id.to_string());
    let left = fs::read_dir(&run_dir).map(|d| d.count()).unwrap_or(0);
    assert_eq!(left, 0, "partial capture must be removed");
    // Same for a tracked-file change that lands in a patch.
    fs::remove_file(src.root.join("notes.txt")).unwrap();
    fs::write(
        src.root.join("a"),
        "token sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 2)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty);
}

#[tokio::test]
async fn unmerged_index_fails_closed() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(r.join("a"), "first\n").unwrap();
    git(r, &["commit", "-qam", "first"]);
    fs::write(r.join("a"), "second\n").unwrap();
    git(r, &["commit", "-qam", "second"]);
    // Reverting the first change conflicts with the second.
    git_fails(r, &["revert", "--no-edit", "HEAD~1"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty);
}

#[tokio::test]
async fn secret_in_committed_content_fails_closed() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(
        src.root.join("cfg.txt"),
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    git(&src.root, &["add", "cfg.txt"]);
    git(&src.root, &["commit", "-m", "add config"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty);
    let run_dir = fx
        ._temp
        .path()
        .join("slots/checkpoints")
        .join(src.run_id.to_string());
    assert_eq!(fs::read_dir(&run_dir).map(|d| d.count()).unwrap_or(0), 0);
}

#[tokio::test]
async fn artifact_outside_run_dir_and_tampered_bundle_rejected() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(src.root.join("c.txt"), "c\n").unwrap();
    git(&src.root, &["add", "c.txt"]);
    git(&src.root, &["commit", "-m", "c"]);
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap();
    let dst = second_slot(&fx).await;
    let clean = status(&dst.root);

    // Hash-correct copy of the patch, but outside the run's directory.
    let outside = fx._temp.path().join("elsewhere.patch");
    fs::copy(&m.staged_patch.path, &outside).unwrap();
    let mut moved = m.clone();
    moved.staged_patch.path = outside;
    let err = fx
        .manager
        .restore_checkpoint(&dst, &moved)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");

    // Tampered bundle.
    let bundle = m.commits.as_ref().unwrap().path.clone();
    let good = fs::read(&bundle).unwrap();
    let mut bad = good.clone();
    bad.push(0);
    fs::write(&bundle, &bad).unwrap();
    let err = fx.manager.restore_checkpoint(&dst, &m).await.unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");
    assert_eq!(status(&dst.root), clean);
    assert_eq!(
        git(&dst.root, &["rev-parse", "HEAD"]).trim(),
        src.base_commit.as_str()
    );
    fs::write(&bundle, &good).unwrap();
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
}

#[tokio::test]
async fn secret_removed_in_later_commit_still_fails_closed() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(
        r.join("cfg.txt"),
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    git(r, &["add", "cfg.txt"]);
    git(r, &["commit", "-m", "add"]);
    git(r, &["rm", "-q", "cfg.txt"]);
    git(r, &["commit", "-m", "remove"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty);
    let run_dir = fx
        ._temp
        .path()
        .join("slots/checkpoints")
        .join(src.run_id.to_string());
    assert_eq!(fs::read_dir(&run_dir).map(|d| d.count()).unwrap_or(0), 0);
}

#[tokio::test]
async fn bundle_of_a_different_head_is_rejected() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(r.join("c1.txt"), "1\n").unwrap();
    git(r, &["add", "c1.txt"]);
    git(r, &["commit", "-m", "c1"]);
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap();
    // A valid bundle of a later commit, with the manifest hash updated to match.
    fs::write(r.join("c2.txt"), "2\n").unwrap();
    git(r, &["add", "c2.txt"]);
    git(r, &["commit", "-m", "c2"]);
    let other = fx._temp.path().join("other.bundle");
    git(
        r,
        &[
            "bundle",
            "create",
            "--quiet",
            other.to_str().unwrap(),
            "HEAD",
            &format!("^{}", src.base_commit.as_str()),
        ],
    );
    let bytes = fs::read(&other).unwrap();
    let art = m.commits.as_ref().unwrap();
    fs::write(&art.path, &bytes).unwrap();
    let mut forged = m.clone();
    forged.commits.as_mut().unwrap().sha256 = hex::encode(Sha256::digest(&bytes));
    let dst = second_slot(&fx).await;
    let err = fx
        .manager
        .restore_checkpoint(&dst, &forged)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::CorruptCheckpoint, "{err}");
    assert!(err.message.contains("does not match manifest"), "{err}");
}

fn assert_dirty_and_empty(
    fx: &Fx,
    src: &Workspace,
    err: rookery_core::traits::runtime::RuntimeError,
) {
    assert_eq!(err.kind, RuntimeErrorKind::Dirty, "{err}");
    let run_dir = fx
        ._temp
        .path()
        .join("slots/checkpoints")
        .join(src.run_id.to_string());
    assert_eq!(fs::read_dir(&run_dir).map(|d| d.count()).unwrap_or(0), 0);
}

#[tokio::test]
async fn non_utf8_commit_does_not_disable_history_scan() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(
        r.join("cfg.txt"),
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    git(r, &["add", "cfg.txt"]);
    git(r, &["commit", "-m", "add"]);
    // Latin-1 text: one invalid UTF-8 byte in a different commit.
    fs::write(r.join("latin1.txt"), b"caf\xe9\n").unwrap();
    git(r, &["add", "latin1.txt"]);
    git(r, &["commit", "-m", "latin1"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
}

#[tokio::test]
async fn non_utf8_patch_does_not_disable_scan() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(
        r.join("a"),
        b"caf\xe9\ntoken sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
    // Untracked file with a non-UTF-8 byte next to a token.
    git(r, &["checkout", "--", "a"]);
    fs::write(
        r.join("blob.bin"),
        b"\xff\x00key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 2)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
}

#[tokio::test]
async fn no_diff_attribute_in_history_does_not_hide_secret() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    fs::write(r.join(".gitattributes"), "* -diff\n").unwrap();
    fs::write(
        r.join("cfg.txt"),
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
    )
    .unwrap();
    git(r, &["add", ".gitattributes", "cfg.txt"]);
    git(r, &["commit", "-m", "hide"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
}

#[tokio::test]
async fn no_diff_attribute_in_patches_does_not_hide_secret() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    // Committed attribute (clean history); the token is an uncommitted change.
    fs::write(r.join(".gitattributes"), "* -diff\n").unwrap();
    git(r, &["add", ".gitattributes"]);
    git(r, &["commit", "-m", "attrs"]);
    fs::write(r.join("a"), "token sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n").unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
    git(r, &["add", "a"]);
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 2)
        .await
        .unwrap_err();
    assert_dirty_and_empty(&fx, &src, err);
}

/// ADR 0018: identifiers the log redactor over-matches (`max_tokens: 1024`,
/// `let token = ...`, `password_hash: ...`) are ordinary code. In a diff, a
/// commit (content and message) and an untracked file they never refuse the
/// checkpoint, and the capture restores faithfully.
#[tokio::test]
async fn ordinary_identifiers_are_not_credentials() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let r = &src.root;
    let lines = "max_tokens: 1024,\nlet token = parse(x);\npassword_hash: String,\n";
    fs::write(r.join("model.rs"), lines).unwrap();
    git(r, &["add", "model.rs"]);
    git(
        r,
        &[
            "commit",
            "-m",
            "let token = parse(x);\n\nmax_tokens: 1024, password_hash: String,",
        ],
    );
    fs::write(r.join("a"), lines).unwrap();
    fs::write(r.join("notes.txt"), lines).unwrap();
    let m = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .expect("ordinary code is checkpointed");
    let dst = second_slot(&fx).await;
    fx.manager.restore_checkpoint(&dst, &m).await.unwrap();
    assert_eq!(
        fs::read_to_string(dst.root.join("notes.txt")).unwrap(),
        lines
    );
    assert_eq!(fs::read_to_string(dst.root.join("a")).unwrap(), lines);
    assert_eq!(status(&src.root), status(&dst.root));
}

/// A file over the per-file scan cap is never skipped: the capture fails
/// closed with a reason naming the limit, and leaves nothing behind.
#[tokio::test]
async fn file_over_the_scan_cap_fails_closed() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    let big = vec![b'x'; (rookery_runtime::DEFAULT_CHECKPOINT_SCAN_FILE_BYTES + 1) as usize];
    fs::write(src.root.join("big.bin"), &big).unwrap();
    let err = fx
        .manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert!(err.message.contains("scan limit"), "{err}");
    assert_dirty_and_empty(&fx, &src, err);
}

/// Files each under the per-file cap that together exceed the aggregate
/// cap fail closed too; so does committed history over the cap.
#[tokio::test]
async fn aggregate_over_the_scan_cap_fails_closed() {
    let temp = tempfile::tempdir().unwrap();
    let fx = fixture().await;
    let limits = rookery_runtime::CheckpointScanLimits {
        per_file_bytes: 4096,
        total_bytes: 10_000,
    };
    let runtime = RuntimeLabel::new("pilot").unwrap();
    let cfg = RuntimeConfig {
        kind: RuntimeKind::Native,
        attended: true,
        engine: None,
        image: None,
        launcher: None,
        env_allowlist: vec![],
    };
    let manager = Manager::new(&temp.path().join("slots"), BTreeMap::from([(runtime, cfg)]))
        .await
        .unwrap()
        .with_checkpoint_scan_limits(limits);
    let src = manager.provision(fx.req.clone()).await.unwrap();
    for i in 0..3 {
        fs::write(src.root.join(format!("part{i}.txt")), vec![b'a' + i; 4000]).unwrap();
    }
    let err = manager
        .capture_checkpoint(&src, TaskId::new(), 1)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty, "{err}");
    assert!(err.message.contains("scan limit"), "{err}");
    let run_dir = temp
        .path()
        .join("slots/checkpoints")
        .join(src.run_id.to_string());
    assert_eq!(fs::read_dir(&run_dir).map(|d| d.count()).unwrap_or(0), 0);
    // Under the caps the same workspace (two parts) is captured.
    fs::remove_file(src.root.join("part2.txt")).unwrap();
    manager
        .capture_checkpoint(&src, TaskId::new(), 2)
        .await
        .expect("under the caps");
    // Committed history over the per-file cap fails closed.
    for i in 0..2 {
        fs::remove_file(src.root.join(format!("part{i}.txt"))).unwrap();
    }
    fs::write(src.root.join("hist.txt"), vec![b'z'; 5000]).unwrap();
    git(&src.root, &["add", "hist.txt"]);
    git(&src.root, &["commit", "-m", "big"]);
    let err = manager
        .capture_checkpoint(&src, TaskId::new(), 3)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Dirty, "{err}");
    assert!(err.message.contains("scan limit"), "{err}");
}

/// `recovery resume --continue-in-place`: a fresh manager (a restarted
/// daemon) re-adopts the original worktree from disk, only for its own
/// repository, and can work with it again; nothing is captured.
#[tokio::test]
async fn worktree_is_adopted_in_place_after_a_restart() {
    let fx = fixture().await;
    let src = fx.manager.provision(fx.req.clone()).await.unwrap();
    fs::write(src.root.join("work.txt"), "kept in place\n").unwrap();
    // Same daemon: the live slot is adopted as is.
    fx.manager
        .adopt_workspace(&src, &fx.req.repository, src.worker_id)
        .await
        .unwrap();
    let runtime = RuntimeLabel::new("pilot").unwrap();
    let cfg = RuntimeConfig {
        kind: RuntimeKind::Native,
        attended: true,
        engine: None,
        image: None,
        launcher: None,
        env_allowlist: vec![],
    };
    let restarted = Manager::new(
        &fx._temp.path().join("slots"),
        BTreeMap::from([(runtime, cfg)]),
    )
    .await
    .unwrap();
    // Unknown to the new manager until adopted.
    assert!(restarted.checkpoint(&src).await.is_err());
    // Never for another repository.
    let other = fx._temp.path().join("other");
    fs::create_dir(&other).unwrap();
    git(&other, &["init", "-b", "main"]);
    let err = restarted
        .adopt_workspace(&src, &other, src.worker_id)
        .await
        .unwrap_err();
    assert_eq!(err.kind, RuntimeErrorKind::Isolation, "{err}");
    // Never with tampered directories.
    let mut moved = src.clone();
    moved.root = fx._temp.path().join("repo");
    assert!(restarted
        .adopt_workspace(&moved, &fx.req.repository, src.worker_id)
        .await
        .is_err());
    let next = WorkerId::new();
    let adopted = restarted
        .adopt_workspace(&src, &fx.req.repository, next)
        .await
        .unwrap();
    assert_eq!(adopted.worker_id, next, "ownership moves to the new worker");
    assert_eq!(adopted.root, src.root);
    restarted.checkpoint(&adopted).await.unwrap();
    assert_eq!(
        fs::read_to_string(src.root.join("work.txt")).unwrap(),
        "kept in place\n"
    );
}
