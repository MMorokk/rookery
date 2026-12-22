use super::*;
use rookery_core::redact::redact;
use std::process::Stdio;
use tokio::process::Command;

// No ambient GIT_*, system/global filters, replacement objects or repository hooks.
fn command(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_ALLOW_PROTOCOL", "file")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "submodule.recurse=false",
            "-c",
            "diff.external=",
            "-c",
            "protocol.ext.allow=never",
        ])
        .current_dir(dir)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    cmd
}
async fn output(cmd: &mut Command) -> Result<Vec<u8>> {
    let out = cmd.output().await.map_err(io)?;
    if !out.status.success() {
        return Err(RuntimeError::new(Git, "Git operation failed"));
    }
    Ok(out.stdout)
}
pub(super) async fn git(dir: &Path, args: &[&str]) -> Result<Vec<u8>> {
    output(command(dir).args(args)).await
}
/// `git` whose stdout may not exceed `cap` bytes: past it the command is
/// killed and `over` is returned, so a huge output is never buffered whole.
pub(super) async fn git_capped(
    dir: &Path,
    args: &[&str],
    cap: u64,
    over: impl FnOnce() -> RuntimeError,
) -> Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut child = command(dir)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(io)?;
    let stdout = child.stdout.take().ok_or_else(isolation)?;
    let mut bytes = Vec::new();
    stdout
        .take(cap.saturating_add(1))
        .read_to_end(&mut bytes)
        .await
        .map_err(io)?;
    if bytes.len() as u64 > cap {
        let _ = child.kill().await;
        return Err(over());
    }
    if !child.wait().await.map_err(io)?.success() {
        return Err(RuntimeError::new(Git, "Git operation failed"));
    }
    Ok(bytes)
}
pub(super) async fn head(dir: &Path) -> Result<CommitSha> {
    let out = git(dir, &["rev-parse", "--verify", "HEAD^{commit}"]).await?;
    CommitSha::new(String::from_utf8_lossy(&out).trim()).map_err(|_| isolation())
}
async fn metadata(root: &Path, kind: CheckoutIsolation) -> Result<Vec<u8>> {
    let mut file = root.join(".git");
    if kind == CheckoutIsolation::Clone {
        for entry in [
            "commondir",
            "config.worktree",
            "objects/info/alternates",
            "info/grafts",
        ] {
            if fs::try_exists(file.join(entry)).await.map_err(io)? {
                return Err(isolation());
            }
        }
        file.push("config")
    }
    if fs::canonicalize(&file).await.map_err(io)? != file
        || !fs::metadata(&file).await.map_err(io)?.is_file()
    {
        return Err(isolation());
    }
    fs::read(file).await.map_err(io)
}
pub(super) async fn verify(slot: &Slot) -> Result<CommitSha> {
    let root = &slot.workspace.root;
    if metadata(root, slot.isolation).await? != slot.metadata {
        return Err(isolation());
    }
    if let Some(branch) = &slot.workspace.branch {
        let actual = git(root, &["symbolic-ref", "HEAD"]).await?;
        if actual != format!("refs/heads/{branch}\n").as_bytes() {
            return Err(isolation());
        }
    }
    head(root).await
}
pub(super) async fn provision(base: &Path, r: WorkspaceRequest, kind: RuntimeKind) -> Result<Slot> {
    let repository = fs::canonicalize(&r.repository).await.map_err(io)?;
    if !r.repository.is_absolute()
        || base.starts_with(&repository)
        || r.branch.is_some() == r.read_only
    {
        return Err(isolation());
    }
    if !git(&repository, &["rev-parse", "--show-prefix"])
        .await?
        .eq(b"\n")
    {
        return Err(isolation());
    }
    let sha = r.base_commit.as_str();
    if git(&repository, &["cat-file", "-t", sha]).await? != b"commit\n" {
        return Err(isolation());
    }
    if let Some(name) = &r.branch {
        if name.starts_with('-') || name == "HEAD" || name.contains("@{") {
            return Err(isolation());
        }
        git(
            &repository,
            &["check-ref-format", &format!("refs/heads/{name}")],
        )
        .await?;
    }
    let id = WorkspaceId::new();
    let dir = base.join(id.to_string());
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(&dir).await.map_err(io)?;
    let root = dir.join("repo");
    let temp_dir = dir.join("tmp");
    let config_dir = dir.join("config");
    builder.create(&temp_dir).await.map_err(io)?;
    builder.create(&config_dir).await.map_err(io)?;
    match r.isolation {
        CheckoutIsolation::Worktree => {
            let mut cmd = command(&repository);
            cmd.args(["worktree", "add"]);
            if let Some(branch) = &r.branch {
                cmd.arg("-b").arg(branch);
            } else {
                cmd.arg("--detach");
            }
            output(cmd.arg("--").arg(&root).arg(sha)).await?;
        }
        CheckoutIsolation::Clone => {
            output(
                command(&repository)
                    .args([
                        "clone",
                        "--no-local",
                        "--no-checkout",
                        "--no-tags",
                        &format!("--revision={sha}"),
                        "--",
                    ])
                    .arg(&repository)
                    .arg(&root),
            )
            .await?;
            git(&root, &["remote", "remove", "origin"]).await?;
            if let Some(branch) = &r.branch {
                git(&root, &["switch", "-c", branch, sha]).await?;
            } else {
                git(&root, &["switch", "--detach", sha]).await?;
            }
        }
    }
    if head(&root).await? != r.base_commit {
        return Err(isolation());
    }
    let metadata = metadata(&root, r.isolation).await?;
    let workspace = Workspace {
        id,
        run_id: r.run_id,
        worker_id: r.worker_id,
        runtime: r.runtime,
        kind,
        root,
        branch: r.branch,
        base_commit: r.base_commit,
        temp_dir,
        config_dir,
        read_only: r.read_only,
        created_at: Timestamp::now_utc(),
    };
    Ok(Slot {
        workspace,
        repository,
        isolation: r.isolation,
        metadata,
        active: None,
        restarts: 0,
        integrated: None,
        removed: false,
        #[cfg(unix)]
        broker: Default::default(),
    })
}
/// Re-register an existing native worktree slot (continue in place after a
/// restart). Fails closed unless the directories are exactly the ones
/// `provision` lays out under `base`, the checkout is a worktree of
/// `repository`, it is on its recorded branch and descends from its base.
pub(super) async fn adopt(base: &Path, w: &Workspace, repository: &Path) -> Result<Slot> {
    let repository = fs::canonicalize(repository).await.map_err(io)?;
    let dir = base.join(w.id.to_string());
    if base.starts_with(&repository)
        || w.branch.is_none()
        || w.root != dir.join("repo")
        || w.temp_dir != dir.join("tmp")
        || w.config_dir != dir.join("config")
    {
        return Err(isolation());
    }
    for path in [&w.root, &w.temp_dir, &w.config_dir] {
        if fs::canonicalize(path).await.map_err(io)? != *path {
            return Err(isolation());
        }
    }
    let metadata = metadata(&w.root, CheckoutIsolation::Worktree).await?;
    let common = ["rev-parse", "--path-format=absolute", "--git-common-dir"];
    if git(&w.root, &common).await? != git(&repository, &common).await? {
        return Err(isolation());
    }
    let slot = Slot {
        workspace: w.clone(),
        repository,
        isolation: CheckoutIsolation::Worktree,
        metadata,
        active: None,
        restarts: 0,
        integrated: None,
        removed: false,
        #[cfg(unix)]
        broker: Default::default(),
    };
    verify(&slot).await?;
    git(
        &w.root,
        &[
            "merge-base",
            "--is-ancestor",
            w.base_commit.as_str(),
            "HEAD",
        ],
    )
    .await
    .map_err(|_| isolation())?;
    Ok(slot)
}
pub(super) async fn status(dir: &Path) -> Result<Vec<u8>> {
    git(
        dir,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
            "--ignored",
            "--ignore-submodules=none",
        ],
    )
    .await
}

pub(super) async fn integrate(
    slot: &Slot,
    target: &Path,
    reviewed: &CommitSha,
) -> Result<CommitSha> {
    let w = &slot.workspace;
    let common = ["rev-parse", "--path-format=absolute", "--git-common-dir"];
    if !target.is_absolute()
        || target.starts_with(w.root.parent().ok_or_else(isolation)?)
        || git(target, &common).await? != git(&slot.repository, &common).await?
    {
        return Err(isolation());
    }
    if w.read_only
        || &verify(slot).await? != reviewed
        || !status(&w.root).await?.is_empty()
        || !status(target).await?.is_empty()
    {
        return Err(dirty());
    }
    git(
        &w.root,
        &[
            "merge-base",
            "--is-ancestor",
            w.base_commit.as_str(),
            reviewed.as_str(),
        ],
    )
    .await?;
    git(
        target,
        &[
            "merge-base",
            "--is-ancestor",
            w.base_commit.as_str(),
            "HEAD",
        ],
    )
    .await?;
    if slot.isolation == CheckoutIsolation::Clone {
        output(
            command(target)
                .args([
                    "-c",
                    "fetch.fsckObjects=true",
                    "fetch",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--",
                ])
                .arg(&w.root)
                .arg(reviewed.as_str()),
        )
        .await?;
    }
    git(
        target,
        &["merge", "--no-ff", "--no-edit", "--", reviewed.as_str()],
    )
    .await?;
    head(target).await
}

pub(super) async fn checkpoint(slot: &Slot) -> Result<Checkpoint> {
    let w = &slot.workspace;
    let commit = verify(slot).await?;
    let mut patch_path = None;
    if !status(&w.root).await?.is_empty() {
        // Intent-to-add in a disposable index includes new files without
        // modifying the worker index or creating blobs for their contents.
        let dir = w.root.parent().ok_or_else(isolation)?;
        let name = WorkspaceId::new().to_string();
        let index = dir.join(format!("{name}.index"));
        let private = || {
            let mut cmd = command(&w.root);
            cmd.env("GIT_INDEX_FILE", &index);
            cmd
        };
        output(private().args(["read-tree", "HEAD"])).await?;
        output(private().args(["add", "--intent-to-add", "--all", "--", "."])).await?;
        let patch = output(private().args([
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--binary",
            "--full-index",
            "HEAD",
            "--",
        ]))
        .await?;
        fs::remove_file(index).await.map_err(io)?;
        let text = std::str::from_utf8(&patch).map_err(|_| dirty())?;
        if redact(text) != text {
            return Err(dirty());
        }
        if !patch.is_empty() {
            let path = dir.join(format!("{name}.patch"));
            let mut file = fs::File::create_new(&path).await.map_err(io)?;
            tokio::io::AsyncWriteExt::write_all(&mut file, &patch)
                .await
                .map_err(io)?;
            file.sync_all().await.map_err(io)?;
            patch_path = Some(path);
        }
    }
    Ok(Checkpoint {
        workspace_id: w.id,
        commit: Some(commit),
        patch_path,
        at: Timestamp::now_utc(),
    })
}

pub(super) async fn cleanup(slot: &Slot, mode: CleanupMode) -> Result<CleanupReport> {
    let w = &slot.workspace;
    let tip = verify(slot).await?;
    if tip != w.base_commit && slot.integrated.as_ref() != Some(&tip) {
        return Err(dirty());
    }
    let changes = status(&w.root).await?;
    let mut preserved_patch = None;
    if !changes.is_empty() {
        // Never discard ignored, untracked, staged, conflicted or submodule
        // state. A single patch cannot faithfully reconstruct all of it.
        if mode != CleanupMode::PreserveThenRemove
            || !changes
                .split(|b| *b == 0)
                .filter(|x| !x.is_empty())
                .all(|x| x.starts_with(b" M ") || x.starts_with(b" D "))
        {
            return Err(dirty());
        }
        let cp = checkpoint(slot).await?;
        preserved_patch = Some(cp.patch_path.ok_or_else(dirty)?);
        if status(&w.root).await? != changes || verify(slot).await? != tip {
            return Err(dirty());
        }
        git(&w.root, &["restore", "--worktree", "--", "."]).await?;
        if !status(&w.root).await?.is_empty() {
            return Err(dirty());
        }
    }
    match slot.isolation {
        CheckoutIsolation::Worktree => {
            output(
                command(&slot.repository)
                    .args(["worktree", "remove", "--"])
                    .arg(&w.root),
            )
            .await?;
        }
        CheckoutIsolation::Clone => {
            // A clone may contain other branches, stashes or detached commits.
            // Retire it intact outside the active checkout path.
            let archive = w.root.with_file_name("retired");
            if fs::try_exists(&archive).await.map_err(io)? {
                return Err(dirty());
            }
            fs::rename(&w.root, archive).await.map_err(io)?;
        }
    }
    Ok(CleanupReport {
        removed: true,
        preserved_patch,
    })
}

/// Apply already-verified patch bytes fed on stdin (no re-read of a path, so
/// the verified bytes are exactly what is applied). `index` also stages;
/// otherwise new files are marked intent-to-add so `git add -N` state survives.
pub(super) async fn apply(dir: &Path, patch: &[u8], index: bool) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut cmd = command(dir);
    cmd.args(["apply", "--binary", "--whitespace=nowarn"]);
    cmd.arg(if index { "--index" } else { "--intent-to-add" });
    cmd.arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().map_err(io)?;
    let mut stdin = child.stdin.take().ok_or_else(isolation)?;
    let write = stdin.write_all(patch).await;
    drop(stdin);
    let status = child.wait().await.map_err(io)?;
    if write.is_err() || !status.success() {
        return Err(RuntimeError::new(Git, "Git operation failed"));
    }
    Ok(())
}
