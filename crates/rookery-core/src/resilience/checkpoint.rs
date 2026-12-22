//! Checkpoint manifest: a verifiable description of a worktree state that a
//! failed-over task can resume from (spec 8.1, ADR 0016).
//!
//! The manifest only references artifacts (patches, file blobs) by path and
//! SHA-256; the runtime that captured them verifies every hash before a
//! restore touches anything.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::ids::TaskId;
use crate::timestamp::Timestamp;

/// Current manifest schema version.
pub const CHECKPOINT_MANIFEST_VERSION: u32 = 1;

/// A file or symlink that Git does not track.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    /// Path relative to the checkout root.
    pub path: PathBuf,
    /// Lower-case hex SHA-256 of the file content (of the link target text for
    /// a symlink).
    pub sha256: String,
    /// Permission bits (`0o777` mask); `0` for symlinks.
    pub mode: u32,
    /// Link target, recorded verbatim and never followed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<PathBuf>,
}

/// A content-addressed artifact on disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    /// Absolute path of the artifact.
    pub path: PathBuf,
    /// Lower-case hex SHA-256 of its bytes.
    pub sha256: String,
}

/// Manifest of one captured checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointManifest {
    /// Schema version (currently 1).
    pub version: u32,
    /// Task the checkpoint belongs to.
    pub task: TaskId,
    /// Task generation at capture time (fences stale checkpoints).
    pub generation: u64,
    /// Commit the workspace was provisioned from.
    pub base: String,
    /// Commit at HEAD when captured.
    pub head: String,
    /// `git diff --cached --binary` (HEAD to index).
    pub staged_patch: ArtifactRef,
    /// `git diff --binary` (index to worktree, tracked files).
    pub unstaged_patch: ArtifactRef,
    /// Bundle of commits between `base` and `head` (present when they differ),
    /// so restore works without the source object store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits: Option<ArtifactRef>,
    /// Untracked, non-ignored files and symlinks.
    #[serde(default)]
    pub untracked: Vec<FileEntry>,
    /// Tracked files deleted in the worktree but not staged.
    #[serde(default)]
    pub deletions: Vec<PathBuf>,
    /// Plan revision the worker was executing.
    #[serde(default)]
    pub plan_revision: Option<u32>,
    /// Scope revision in force.
    #[serde(default)]
    pub scope_revision: Option<u32>,
    /// Last peer-message cursor consumed.
    #[serde(default)]
    pub message_cursor: Option<u64>,
    /// Questions awaiting an operator answer.
    #[serde(default)]
    pub pending_questions: Vec<String>,
    /// Capture time.
    pub created_at: Timestamp,
}

impl CheckpointManifest {
    /// `sha256:<hex>` over the canonical JSON form of the manifest.
    pub fn digest(&self) -> String {
        ContentDigest::of_canonical(self)
            .expect("checkpoint manifest is always serializable")
            .to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> CheckpointManifest {
        let art = ArtifactRef {
            path: "/s/p".into(),
            sha256: "00".into(),
        };
        CheckpointManifest {
            version: CHECKPOINT_MANIFEST_VERSION,
            task: TaskId::new(),
            generation: 3,
            base: "a".into(),
            head: "b".into(),
            staged_patch: art.clone(),
            unstaged_patch: art,
            commits: None,
            untracked: vec![],
            deletions: vec![],
            plan_revision: None,
            scope_revision: None,
            message_cursor: None,
            pending_questions: vec![],
            created_at: Timestamp::now_utc(),
        }
    }

    #[test]
    fn digest_is_stable_and_sensitive() {
        let m = sample();
        assert_eq!(m.digest(), m.clone().digest());
        assert!(m.digest().starts_with("sha256:"));
        let mut other = m.clone();
        other.generation = 4;
        assert_ne!(m.digest(), other.digest());
        let back: CheckpointManifest =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back.digest(), m.digest());
    }
}
