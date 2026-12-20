//! Checkpoint manifest capture and restore (spec 8.1).
//!
//! Capture reads only the workspace (no worker cooperation) and never mutates
//! it. Artifacts live under the daemon-owned state directory, are written with
//! 0600 permissions via temp file + rename, and are referenced by SHA-256.
//! Restore verifies every artifact hash before it changes the target, and the
//! resulting tree and index against the manifest afterwards. Symlinks are
//! recorded as link text and never followed.
use super::git::{git, head, status, verify};
use super::*;
use rookery_core::ids::TaskId;
use rookery_core::resilience::checkpoint::{
    ArtifactRef, CheckpointManifest, FileEntry, CHECKPOINT_MANIFEST_VERSION,
};
use sha2::{Digest, Sha256};
use std::os::unix::fs::PermissionsExt;
use std::path::Component;
use tokio::io::AsyncWriteExt;

/// Largest untracked file captured; bigger ones fail closed.
const MAX_UNTRACKED_BYTES: u64 = 64 * 1024 * 1024;

fn corrupt(message: &'static str) -> RuntimeError {
    RuntimeError::new(CorruptCheckpoint, message)
}
fn unsupported(message: &'static str) -> RuntimeError {
    RuntimeError::new(Unsupported, message)
}
fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn is_sha(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
/// Relative, normalized, outside `.git`.
fn relative(p: &Path) -> bool {
    let mut parts = p.components().peekable();
    parts.peek().is_some() && parts.all(|c| matches!(c, Component::Normal(n) if n != ".git"))
}

struct Snapshot {
    head: String,
    staged: Vec<u8>,
    unstaged: Vec<u8>,
    untracked: Vec<FileEntry>,
    deletions: Vec<PathBuf>,
}

async fn paths(root: &Path, args: &[&str]) -> Result<Vec<PathBuf>> {
    let out = git(root, args).await?;
    let mut list = Vec::new();
    for raw in out.split(|b| *b == 0).filter(|x| !x.is_empty()) {
        let text = std::str::from_utf8(raw).map_err(|_| unsupported("non-UTF-8 path"))?;
        if text.ends_with('/') {
            return Err(unsupported("nested repository in checkout"));
        }
        let path = PathBuf::from(text);
        if !relative(&path) {
            return Err(isolation());
        }
        list.push(path);
    }
    Ok(list)
}

async fn describe(root: &Path, rel: &Path) -> Result<FileEntry> {
    let full = root.join(rel);
    let meta = fs::symlink_metadata(&full).await.map_err(io)?;
    if meta.file_type().is_symlink() {
        let target = fs::read_link(&full).await.map_err(io)?;
        let text = target
            .to_str()
            .ok_or_else(|| unsupported("non-UTF-8 symlink target"))?;
        return Ok(FileEntry {
            path: rel.to_owned(),
            sha256: sha(text.as_bytes()),
            mode: 0,
            symlink_target: Some(target),
        });
    }
    if !meta.is_file() {
        return Err(unsupported("untracked entry is not a regular file"));
    }
    if meta.len() > MAX_UNTRACKED_BYTES {
        return Err(unsupported("untracked file too large to checkpoint"));
    }
    let bytes = fs::read(&full).await.map_err(io)?;
    Ok(FileEntry {
        path: rel.to_owned(),
        sha256: sha(&bytes),
        mode: meta.permissions().mode() & 0o777,
        symlink_target: None,
    })
}

/// `git diff` arguments for the persisted patch (`--binary`, faithful apply)
/// or for the credential scan (`--text`: repository `-diff`/`binary`
/// attributes are untrusted and must not turn content into base85).
fn diff_args<'a>(scan: bool, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec![
        "diff",
        if scan { "--text" } else { "--binary" },
        "--full-index",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--no-renames",
        "--src-prefix=a/",
        "--dst-prefix=b/",
    ];
    args.extend_from_slice(extra);
    args
}

async fn snapshot(root: &Path) -> Result<Snapshot> {
    let staged = git(root, &diff_args(false, &["--cached"])).await?;
    let unstaged = git(root, &diff_args(false, &[])).await?;
    let mut untracked = Vec::new();
    for rel in paths(root, &["ls-files", "--others", "--exclude-standard", "-z"]).await? {
        untracked.push(describe(root, &rel).await?);
    }
    untracked.sort_by(|a, b| a.path.cmp(&b.path));
    let mut deletions = paths(root, &["ls-files", "--deleted", "-z"]).await?;
    deletions.sort();
    Ok(Snapshot {
        head: head(root).await?.as_str().to_owned(),
        staged,
        unstaged,
        untracked,
        deletions,
    })
}

async fn private_dir(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(path).await.map_err(io)
}

/// Temp file + rename, so a crash never leaves a truncated artifact.
async fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let name = path.file_name().ok_or_else(isolation)?.to_string_lossy();
    let tmp = path.with_file_name(format!(".{name}.{}.tmp", WorkspaceId::new()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)
        .await
        .map_err(io)?;
    let written = async {
        file.write_all(bytes).await?;
        file.sync_all().await
    }
    .await;
    drop(file);
    if written.is_err() || fs::rename(&tmp, path).await.is_err() {
        let _ = fs::remove_file(&tmp).await;
        return Err(RuntimeError::new(Io, "runtime I/O failed"));
    }
    Ok(())
}

async fn artifact(path: PathBuf, bytes: &[u8]) -> Result<ArtifactRef> {
    write_atomic(&path, bytes, 0o600).await?;
    Ok(ArtifactRef {
        path,
        sha256: sha(bytes),
    })
}

pub(super) async fn capture(
    slot: &Slot,
    state_root: &Path,
    task: TaskId,
    generation: u64,
) -> Result<CheckpointManifest> {
    let w = &slot.workspace;
    verify(slot).await?;
    quiescent(&w.root).await?;
    let snap = snapshot(&w.root).await?;
    let dir = state_root
        .join("checkpoints")
        .join(w.run_id.to_string())
        .join(format!("{task}-g{generation}-{}", WorkspaceId::new()));
    let result = write_capture(slot, &dir, snap, task, generation).await;
    if result.is_err() {
        let _ = fs::remove_dir_all(&dir).await;
    }
    result
}

/// Fail closed on an unmerged index or an in-progress merge/rebase/pick:
/// the patches cannot represent that state.
async fn quiescent(root: &Path) -> Result<()> {
    if !git(root, &["ls-files", "--unmerged", "-z"])
        .await?
        .is_empty()
    {
        return Err(dirty());
    }
    for name in [
        "MERGE_HEAD",
        "CHERRY_PICK_HEAD",
        "REVERT_HEAD",
        "rebase-merge",
        "rebase-apply",
    ] {
        let out = git(root, &["rev-parse", "--git-path", name]).await?;
        let path = PathBuf::from(String::from_utf8_lossy(&out).trim());
        let path = if path.is_absolute() {
            path
        } else {
            root.join(path)
        };
        if fs::try_exists(&path).await.map_err(io)? {
            return Err(dirty());
        }
    }
    Ok(())
}

/// Credentials must never be persisted: anything redaction would change
/// quarantines the workspace instead of being written to an artifact.
/// Invalid UTF-8 is scanned lossily, never skipped: one latin-1 byte must not
/// disable the scan of everything else in the buffer.
fn clean_text(bytes: &[u8]) -> Result<()> {
    let text = String::from_utf8_lossy(bytes);
    if rookery_core::redact::redact(&text) != text {
        return Err(dirty());
    }
    Ok(())
}

/// Scan a `--text` rendering of the staged and unstaged changes: the
/// persisted `--binary` patches show base85 for anything git (or a
/// repository-controlled attribute) deems binary. The persisted patches are
/// re-rendered afterwards so the scanned text describes the same state.
async fn clean_patches(root: &Path, snap: &Snapshot) -> Result<()> {
    clean_text(&snap.staged)?;
    clean_text(&snap.unstaged)?;
    clean_text(&git(root, &diff_args(true, &["--cached"])).await?)?;
    clean_text(&git(root, &diff_args(true, &[])).await?)?;
    if git(root, &diff_args(false, &["--cached"])).await? != snap.staged
        || git(root, &diff_args(false, &[])).await? != snap.unstaged
    {
        return Err(RuntimeError::new(Io, "checkout changed during checkpoint"));
    }
    Ok(())
}

async fn write_capture(
    slot: &Slot,
    dir: &Path,
    snap: Snapshot,
    task: TaskId,
    generation: u64,
) -> Result<CheckpointManifest> {
    let w = &slot.workspace;
    clean_patches(&w.root, &snap).await?;
    for e in &snap.untracked {
        if let Some(t) = &e.symlink_target {
            clean_text(t.to_string_lossy().as_bytes())?;
        }
    }
    let blobs = dir.join("blobs");
    private_dir(&blobs).await?;
    let staged_patch = artifact(dir.join("staged.patch"), &snap.staged).await?;
    let unstaged_patch = artifact(dir.join("unstaged.patch"), &snap.unstaged).await?;
    for entry in snap.untracked.iter().filter(|e| e.symlink_target.is_none()) {
        let blob = blobs.join(&entry.sha256);
        if fs::try_exists(&blob).await.map_err(io)? {
            continue;
        }
        // Re-hash: the file must not change between listing and copying.
        let bytes = fs::read(w.root.join(&entry.path)).await.map_err(io)?;
        if sha(&bytes) != entry.sha256 {
            return Err(RuntimeError::new(Io, "checkout changed during checkpoint"));
        }
        clean_text(&bytes)?;
        write_atomic(&blob, &bytes, 0o600).await?;
    }
    if snap.head != head(&w.root).await?.as_str() {
        return Err(RuntimeError::new(Io, "checkout changed during checkpoint"));
    }
    // Commits made after base travel in a bundle so restore needs no access
    // to the source object store (clone isolation, deleted branches, gc).
    let commits = if snap.head != w.base_commit.as_str() {
        // The bundle persists every commit and blob in the range, so scan each
        // commit (merges included), not just the net diff: a credential added
        // and removed in later commits is still in the bundle.
        let range = format!("{}..{}", w.base_commit.as_str(), snap.head);
        let history = git(
            &w.root,
            &[
                "log",
                "--format=%B%n%an%n%ae%n%cn%n%ce",
                "--patch",
                // `--text`, not `--binary`: a committed `-diff`/`binary`
                // attribute would otherwise hide content as base85.
                "--text",
                "--full-index",
                "--no-ext-diff",
                "--no-textconv",
                "--no-color",
                "--no-renames",
                "-m",
                &range,
            ],
        )
        .await?;
        clean_text(&history)?;
        let tmp = dir.join(".commits.bundle.tmp");
        git(
            &w.root,
            &[
                "bundle",
                "create",
                "--quiet",
                &tmp.to_string_lossy(),
                "HEAD",
                &format!("^{}", w.base_commit.as_str()),
            ],
        )
        .await?;
        let bytes = fs::read(&tmp).await.map_err(io)?;
        fs::remove_file(&tmp).await.map_err(io)?;
        Some(artifact(dir.join("commits.bundle"), &bytes).await?)
    } else {
        None
    };
    Ok(CheckpointManifest {
        version: CHECKPOINT_MANIFEST_VERSION,
        task,
        generation,
        base: w.base_commit.as_str().to_owned(),
        head: snap.head,
        staged_patch,
        unstaged_patch,
        commits,
        untracked: snap.untracked,
        deletions: snap.deletions,
        plan_revision: None,
        scope_revision: None,
        message_cursor: None,
        pending_questions: Vec::new(),
        created_at: Timestamp::now_utc(),
    })
}

async fn read_verified(path: &Path, expected: &str, confine: &Path) -> Result<Vec<u8>> {
    if !is_sha(expected) {
        return Err(corrupt("malformed artifact digest"));
    }
    // Canonical path must stay inside this run's checkpoint directory.
    let canonical = fs::canonicalize(path)
        .await
        .map_err(|_| corrupt("checkpoint artifact missing or unreadable"))?;
    if !canonical.starts_with(confine) {
        return Err(corrupt("checkpoint artifact outside the run's directory"));
    }
    let bytes = fs::read(&canonical)
        .await
        .map_err(|_| corrupt("checkpoint artifact missing or unreadable"))?;
    if sha(&bytes) != expected {
        return Err(corrupt("checkpoint artifact hash mismatch"));
    }
    Ok(bytes)
}

/// Create missing parent directories, refusing any symlink on the way so a
/// restored link can never redirect a later write outside the checkout.
async fn parents(root: &Path, rel: &Path) -> Result<()> {
    let mut cur = root.to_owned();
    let parent = rel.parent().unwrap_or(Path::new(""));
    for part in parent.components() {
        cur.push(part);
        match fs::symlink_metadata(&cur).await {
            Ok(m) if m.is_dir() => {}
            Ok(_) => return Err(corrupt("checkpoint path crosses a non-directory")),
            Err(_) => fs::create_dir(&cur).await.map_err(io)?,
        }
    }
    Ok(())
}

pub(super) async fn restore(slot: &Slot, state_root: &Path, m: &CheckpointManifest) -> Result<()> {
    let w = &slot.workspace;
    let confine = state_root.join("checkpoints").join(w.run_id.to_string());
    if m.version != CHECKPOINT_MANIFEST_VERSION {
        return Err(corrupt("unsupported checkpoint manifest version"));
    }
    if w.read_only || m.base != w.base_commit.as_str() {
        return Err(isolation());
    }
    let tip = verify(slot).await?;
    if tip != w.base_commit || !status(&w.root).await?.is_empty() {
        return Err(dirty());
    }
    let new_head = CommitSha::new(&m.head).map_err(|_| corrupt("malformed head commit"))?;

    // Verify everything before the target is touched.
    let staged = read_verified(&m.staged_patch.path, &m.staged_patch.sha256, &confine).await?;
    let unstaged =
        read_verified(&m.unstaged_patch.path, &m.unstaged_patch.sha256, &confine).await?;
    let blobs = m
        .staged_patch
        .path
        .parent()
        .ok_or_else(|| corrupt("malformed artifact path"))?
        .join("blobs");
    for e in &m.untracked {
        if !relative(&e.path) {
            return Err(corrupt("untracked path escapes the checkout"));
        }
        match &e.symlink_target {
            Some(t) => {
                if t.to_str().map(|t| sha(t.as_bytes())).as_deref() != Some(e.sha256.as_str()) {
                    return Err(corrupt("symlink target hash mismatch"));
                }
            }
            None => {
                read_verified(&blobs.join(&e.sha256), &e.sha256, &confine).await?;
            }
        }
    }
    if m.deletions.iter().any(|d| !relative(d)) {
        return Err(corrupt("deletion path escapes the checkout"));
    }

    let bundle = match &m.commits {
        Some(c) => Some(read_verified(&c.path, &c.sha256, &confine).await?),
        None => None,
    };

    let root = &w.root;
    if new_head != w.base_commit {
        if let Some(bytes) = &bundle {
            // Private copy of the verified bytes, outside the checkout.
            let file = w
                .root
                .parent()
                .ok_or_else(isolation)?
                .join("restore.bundle");
            write_atomic(&file, bytes, 0o600).await?;
            let fetched = git(
                root,
                &[
                    "-c",
                    "fetch.fsckObjects=true",
                    "fetch",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--",
                    &file.to_string_lossy(),
                    "HEAD",
                ],
            )
            .await;
            let _ = fs::remove_file(&file).await;
            fetched.map_err(|_| corrupt("checkpoint commit bundle rejected"))?;
            let fetch_head = git(root, &["rev-parse", "--verify", "FETCH_HEAD^{commit}"])
                .await
                .map_err(|_| corrupt("checkpoint commit bundle rejected"))?;
            if String::from_utf8_lossy(&fetch_head).trim() != m.head {
                return Err(corrupt("checkpoint bundle head does not match manifest"));
            }
        }
        let commit = format!("{}^{{commit}}", new_head.as_str());
        git(root, &["cat-file", "-e", &commit])
            .await
            .map_err(|_| RuntimeError::new(NotFound, "checkpoint head commit unavailable"))?;
        git(
            root,
            &[
                "merge-base",
                "--is-ancestor",
                w.base_commit.as_str(),
                new_head.as_str(),
            ],
        )
        .await
        .map_err(|_| corrupt("checkpoint head does not descend from base"))?;
        git(root, &["reset", "--hard", "--quiet", new_head.as_str()]).await?;
    }
    if !staged.is_empty() {
        super::git::apply(root, &staged, true).await?;
    }
    if !unstaged.is_empty() {
        super::git::apply(root, &unstaged, false).await?;
    }
    for e in &m.untracked {
        parents(root, &e.path).await?;
        let dest = root.join(&e.path);
        if fs::symlink_metadata(&dest).await.is_ok() {
            return Err(corrupt("untracked path already exists"));
        }
        match &e.symlink_target {
            Some(target) => fs::symlink(target, &dest).await.map_err(io)?,
            None => {
                let bytes = read_verified(&blobs.join(&e.sha256), &e.sha256, &confine).await?;
                write_atomic(&dest, &bytes, e.mode & 0o777).await?;
                // The creation mode is masked by umask; restore it exactly.
                fs::set_permissions(&dest, std::fs::Permissions::from_mode(e.mode & 0o777))
                    .await
                    .map_err(io)?;
            }
        }
    }

    let got = snapshot(root).await?;
    if got.head != m.head
        || sha(&got.staged) != m.staged_patch.sha256
        || sha(&got.unstaged) != m.unstaged_patch.sha256
        || got.untracked != sorted(&m.untracked, |e| e.path.clone())
        || got.deletions != sorted(&m.deletions, |p| p.clone())
    {
        return Err(corrupt("restored checkout does not match the manifest"));
    }
    Ok(())
}

fn sorted<T: Clone, K: Ord>(items: &[T], key: impl Fn(&T) -> K) -> Vec<T> {
    let mut v = items.to_vec();
    v.sort_by_key(key);
    v
}
