//! Runtime manager contract: workspaces, supervised processes, checkpoints.
//!
//! Adapters never spawn processes themselves: they receive a
//! [`ProcessLauncher`] bound to the worker's workspace ([`BoundLauncher`]), so
//! every process runs inside the assigned runtime with a scrubbed environment
//! and is tracked for whole-tree termination.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::config::RuntimeKind;
use crate::error::ErrorCode;
use crate::ids::{CommitSha, ProcessId, RunId, RuntimeLabel, TaskId, WorkerId, WorkspaceId};
use crate::resilience::checkpoint::CheckpointManifest;
use crate::timestamp::Timestamp;

/// Runtime error category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RuntimeErrorKind {
    /// Unknown workspace/process.
    NotFound,
    /// Refused: checkout has unpreserved or unreviewed changes.
    Dirty,
    /// Process failed to start.
    Spawn,
    /// Git command failed.
    Git,
    /// Isolation requirement could not be met (fail preflight).
    Isolation,
    /// Timed out.
    Timeout,
    /// Runtime kind/feature unsupported on this platform.
    Unsupported,
    /// I/O failure.
    Io,
    /// A checkpoint artifact or manifest failed verification.
    CorruptCheckpoint,
}

/// Runtime error (messages are redacted before construction).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("runtime {kind:?}: {message}")]
pub struct RuntimeError {
    /// Category.
    pub kind: RuntimeErrorKind,
    /// Sanitized message.
    pub message: String,
}

impl RuntimeError {
    /// Construct.
    pub fn new(kind: RuntimeErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// API error code.
    pub fn code(&self) -> ErrorCode {
        match self.kind {
            RuntimeErrorKind::NotFound => ErrorCode::NotFound,
            RuntimeErrorKind::Dirty => ErrorCode::Conflict,
            // Not retryable: the artifact will not heal by waiting.
            RuntimeErrorKind::CorruptCheckpoint => ErrorCode::Internal,
            _ => ErrorCode::DependencyUnavailable,
        }
    }
}

/// A command to run with explicit arguments (never shell-interpolated).
#[derive(Clone, PartialEq, Eq)]
pub struct CommandSpec {
    /// Trusted executable path from machine config.
    pub program: PathBuf,
    /// Arguments; must not contain secrets.
    pub args: Vec<String>,
    /// Environment additions on top of the runtime's allowlist. Values may be
    /// sensitive and are never printed by `Debug`.
    pub env: BTreeMap<String, String>,
    /// Working directory (inside the workspace).
    pub cwd: PathBuf,
}

impl fmt::Debug for CommandSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandSpec")
            .field("program", &self.program)
            .field("args", &self.args)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .field("cwd", &self.cwd)
            .finish()
    }
}

/// Identity used to reconcile a process after restart (never PID alone).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProcessIdentity {
    /// Runtime kind.
    pub kind: RuntimeKind,
    /// OS process ID (native) or the launcher PID.
    pub pid: Option<u32>,
    /// Process start marker (e.g. `/proc/<pid>/stat` start time) to detect PID reuse.
    pub start_marker: Option<String>,
    /// Container/VM ID for OCI/VM runtimes.
    pub instance_id: Option<String>,
    /// Process group / job ID for tree termination.
    pub group_id: Option<u32>,
}

/// Liveness on reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessLiveness {
    /// Same process still running.
    Alive,
    /// No longer running.
    Gone,
    /// The PID exists but belongs to a different process (reused); do not kill.
    Mismatch,
}

/// A spawned, supervised process. Pipes are `None` if not captured.
pub struct SupervisedProcess {
    /// Handle ID.
    pub id: ProcessId,
    /// Reconciliation identity.
    pub identity: ProcessIdentity,
    /// stdin.
    pub stdin: Option<Box<dyn AsyncWrite + Send + Unpin>>,
    /// stdout.
    pub stdout: Option<Box<dyn AsyncRead + Send + Unpin>>,
    /// stderr.
    pub stderr: Option<Box<dyn AsyncRead + Send + Unpin>>,
}

impl fmt::Debug for SupervisedProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisedProcess")
            .field("id", &self.id)
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

/// Exit status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitReport {
    /// Exit code, if exited normally.
    pub code: Option<i32>,
    /// Terminating signal (POSIX), if any.
    pub signal: Option<i32>,
}

/// Result of terminating a process tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminationReport {
    /// Exit status of the root process, if observed.
    pub exit: Option<ExitReport>,
    /// True only once every descendant is confirmed gone.
    pub tree_gone: bool,
    /// Whether a forced kill was needed after the grace period.
    pub forced: bool,
}

/// How a writer's checkout is isolated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckoutIsolation {
    /// Linked Git worktree (isolates edits, not credentials/host access).
    Worktree,
    /// Independent clone (for controlled runtimes).
    Clone,
}

/// Request to provision a worker workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceRequest {
    /// Run.
    pub run_id: RunId,
    /// Worker.
    pub worker_id: WorkerId,
    /// Runtime label from machine config.
    pub runtime: RuntimeLabel,
    /// Trusted project repository path.
    pub repository: PathBuf,
    /// Base commit.
    pub base_commit: CommitSha,
    /// Branch to create (writers); `None` for detached read-only checkouts.
    pub branch: Option<String>,
    /// Isolation.
    pub isolation: CheckoutIsolation,
    /// Read-only checkout (reviewers).
    pub read_only: bool,
}

/// A provisioned workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workspace {
    /// ID.
    pub id: WorkspaceId,
    /// Run.
    pub run_id: RunId,
    /// Worker.
    pub worker_id: WorkerId,
    /// Runtime label.
    pub runtime: RuntimeLabel,
    /// Runtime kind.
    pub kind: RuntimeKind,
    /// Checkout root.
    pub root: PathBuf,
    /// Branch, if any.
    pub branch: Option<String>,
    /// Base commit.
    pub base_commit: CommitSha,
    /// Per-slot temporary directory.
    pub temp_dir: PathBuf,
    /// Per-slot harness settings directory (e.g. `CODEX_HOME`).
    pub config_dir: PathBuf,
    /// Read-only.
    pub read_only: bool,
    /// Creation time.
    pub created_at: Timestamp,
}

/// A preserved checkpoint of a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Workspace.
    pub workspace_id: WorkspaceId,
    /// Commit capturing the state, if committed.
    pub commit: Option<CommitSha>,
    /// Patch file preserving uncommitted changes, if any.
    pub patch_path: Option<PathBuf>,
    /// When.
    pub at: Timestamp,
}

/// Cleanup behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupMode {
    /// Refuse if changes are neither committed nor preserved as a patch.
    RefuseIfUnpreserved,
    /// Preserve a patch first, then remove.
    PreserveThenRemove,
}

/// Cleanup result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupReport {
    /// Whether the workspace was removed.
    pub removed: bool,
    /// Patch preserved before removal.
    pub preserved_patch: Option<PathBuf>,
}

/// Spawns and stops processes inside one already-provisioned workspace.
#[async_trait]
pub trait ProcessLauncher: Send + Sync {
    /// Spawn a supervised process (own process group / job / container).
    async fn spawn(&self, cmd: CommandSpec) -> Result<SupervisedProcess, RuntimeError>;
    /// Wait for exit.
    async fn wait(&self, id: ProcessId) -> Result<ExitReport, RuntimeError>;
    /// Terminate the whole tree: graceful signal, then force after `grace`.
    async fn terminate(
        &self,
        id: ProcessId,
        grace: Duration,
    ) -> Result<TerminationReport, RuntimeError>;
}

/// Runtime manager (implemented by `rookery-runtime`).
#[async_trait]
pub trait RuntimeManager: Send + Sync {
    /// Provision an isolated checkout, temp and config dirs for a worker.
    async fn provision(&self, request: WorkspaceRequest) -> Result<Workspace, RuntimeError>;
    /// Spawn a supervised process in a workspace's runtime.
    async fn spawn(
        &self,
        workspace: &Workspace,
        cmd: CommandSpec,
    ) -> Result<SupervisedProcess, RuntimeError>;
    /// Wait for a process to exit.
    async fn wait(&self, id: ProcessId) -> Result<ExitReport, RuntimeError>;
    /// Terminate a process and all descendants.
    async fn terminate_tree(
        &self,
        id: ProcessId,
        grace: Duration,
    ) -> Result<TerminationReport, RuntimeError>;
    /// Check a persisted identity after daemon restart.
    async fn reconcile(&self, identity: &ProcessIdentity) -> Result<ProcessLiveness, RuntimeError>;
    /// Preserve the workspace state (commit or patch).
    async fn checkpoint(&self, workspace: &Workspace) -> Result<Checkpoint, RuntimeError>;
    /// Capture a verifiable manifest of the workspace (staged, unstaged and
    /// untracked state) from the workspace alone. Default: unsupported.
    async fn capture_checkpoint(
        &self,
        workspace: &Workspace,
        task: TaskId,
        generation: u64,
    ) -> Result<CheckpointManifest, RuntimeError> {
        let _ = (workspace, task, generation);
        Err(RuntimeError::new(
            RuntimeErrorKind::Unsupported,
            "checkpoint capture unsupported",
        ))
    }
    /// Restore a manifest into a fresh workspace, verifying every artifact
    /// before changing it and the resulting tree and index afterwards.
    /// After any error the target workspace is in an undefined state and must
    /// be discarded, never reused or handed to a worker.
    async fn restore_checkpoint(
        &self,
        workspace: &Workspace,
        manifest: &CheckpointManifest,
    ) -> Result<(), RuntimeError> {
        let _ = (workspace, manifest);
        Err(RuntimeError::new(
            RuntimeErrorKind::Unsupported,
            "checkpoint restore unsupported",
        ))
    }
    /// Take an existing, quiescent workspace back for a new worker in place
    /// (operator `recovery resume --continue-in-place`, ADR 0018), also after
    /// a daemon restart. `repository` is the trusted project repository it
    /// must belong to. Ownership moves to `worker` (the returned workspace
    /// carries it); the previous owner must be stopped. Nothing is captured
    /// or persisted. Default: unsupported.
    async fn adopt_workspace(
        &self,
        workspace: &Workspace,
        repository: &std::path::Path,
        worker: crate::ids::WorkerId,
    ) -> Result<Workspace, RuntimeError> {
        let _ = (workspace, repository, worker);
        Err(RuntimeError::new(
            RuntimeErrorKind::Unsupported,
            "continuing a workspace in place is unsupported",
        ))
    }
    /// Remove a workspace safely.
    async fn cleanup(
        &self,
        workspace: &Workspace,
        mode: CleanupMode,
    ) -> Result<CleanupReport, RuntimeError>;
}

/// A [`ProcessLauncher`] bound to one workspace of a [`RuntimeManager`].
#[derive(Clone)]
pub struct BoundLauncher {
    runtime: Arc<dyn RuntimeManager>,
    workspace: Workspace,
}

impl BoundLauncher {
    /// Bind.
    pub fn new(runtime: Arc<dyn RuntimeManager>, workspace: Workspace) -> Self {
        Self { runtime, workspace }
    }

    /// The bound workspace.
    pub fn workspace(&self) -> &Workspace {
        &self.workspace
    }
}

#[async_trait]
impl ProcessLauncher for BoundLauncher {
    async fn spawn(&self, cmd: CommandSpec) -> Result<SupervisedProcess, RuntimeError> {
        self.runtime.spawn(&self.workspace, cmd).await
    }

    async fn wait(&self, id: ProcessId) -> Result<ExitReport, RuntimeError> {
        self.runtime.wait(id).await
    }

    async fn terminate(
        &self,
        id: ProcessId,
        grace: Duration,
    ) -> Result<TerminationReport, RuntimeError> {
        self.runtime.terminate_tree(id, grace).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_debug_hides_env_values() {
        let cmd = CommandSpec {
            program: "/usr/bin/codex".into(),
            args: vec!["app-server".into()],
            env: BTreeMap::from([(
                "OPENAI_API_KEY".to_owned(),
                "sk-canary-should-not-print".to_owned(),
            )]),
            cwd: "/tmp".into(),
        };
        let dbg = format!("{cmd:?}");
        assert!(dbg.contains("OPENAI_API_KEY"));
        assert!(!dbg.contains("sk-canary"), "{dbg}");
    }
}
