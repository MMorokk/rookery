//! Runtime-bound worker processes and isolated Git checkouts.
//!
//! See docs/contracts/runtime.md for the trusted launcher interface.
#[cfg(unix)]
mod checkpoint;
mod git;
mod launch;
mod process;

use async_trait::async_trait;
use rookery_core::{
    config::{RuntimeConfig, RuntimeKind},
    ids::{CommitSha, ProcessId, RuntimeLabel, TaskId, WorkspaceId},
    resilience::checkpoint::CheckpointManifest,
    timestamp::Timestamp,
    traits::runtime::*,
};
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    fs,
    sync::{Mutex, RwLock},
};

use RuntimeErrorKind::*;
type Result<T> = std::result::Result<T, RuntimeError>;
fn io(_: std::io::Error) -> RuntimeError {
    RuntimeError::new(Io, "runtime I/O failed")
}
fn isolation() -> RuntimeError {
    RuntimeError::new(Isolation, "invalid or unverified runtime boundary")
}
fn missing() -> RuntimeError {
    RuntimeError::new(NotFound, "no matching runtime record")
}
fn dirty() -> RuntimeError {
    RuntimeError::new(Dirty, "preserve and review the checkout before removal")
}

struct Slot {
    workspace: Workspace,
    repository: PathBuf,
    isolation: CheckoutIsolation,
    metadata: Vec<u8>,
    active: Option<ProcessId>,
    restarts: u32,
    integrated: Option<CommitSha>,
    removed: bool,
    #[cfg(unix)]
    broker: std::sync::Weak<tokio::net::UnixListener>,
}

impl Slot {
    async fn validate(&self, w: &Workspace) -> Result<()> {
        if self.removed || &self.workspace != w {
            return Err(missing());
        }
        for path in [&w.root, &w.temp_dir, &w.config_dir] {
            if fs::canonicalize(path).await.map_err(io)? != *path {
                return Err(isolation());
            }
        }
        Ok(())
    }
}

/// Daemon-owned registry. One launch or restart at a time per workspace.
pub struct Manager {
    root: PathBuf,
    integration: Mutex<()>,
    networks: BTreeMap<RuntimeLabel, RuntimeLabel>,
    configs: BTreeMap<RuntimeLabel, RuntimeConfig>,
    slots: RwLock<HashMap<WorkspaceId, Arc<Mutex<Slot>>>>,
    processes: RwLock<HashMap<ProcessId, Arc<Mutex<process::Tracked>>>>,
}

impl Manager {
    /// Use a private, daemon-owned directory outside the project repositories.
    pub async fn new(root: &Path, configs: BTreeMap<RuntimeLabel, RuntimeConfig>) -> Result<Self> {
        fs::create_dir_all(root).await.map_err(io)?;
        let root = fs::canonicalize(root).await.map_err(io)?;
        Ok(Self {
            root,
            integration: Mutex::new(()),
            networks: Default::default(),
            configs,
            slots: Default::default(),
            processes: Default::default(),
        })
    }
    /// Attach only a named, operator-managed OCI network. Engine modes and
    /// colon/comma options cannot be expressed as a prefixed RuntimeLabel.
    /// The caller verifies the network egress policy before enabling it.
    pub fn with_oci_network(mut self, label: RuntimeLabel, network: &str) -> Result<Self> {
        if self
            .configs
            .get(&label)
            .is_none_or(|cfg| cfg.kind != RuntimeKind::Oci)
            || !network.starts_with("rookery-")
            || network.len() <= 8
        {
            return Err(isolation());
        }
        let network = RuntimeLabel::new(network).map_err(|_| isolation())?;
        self.networks.insert(label, network);
        Ok(self)
    }
    async fn slot(&self, w: &Workspace) -> Result<tokio::sync::OwnedMutexGuard<Slot>> {
        let slot = self
            .slots
            .read()
            .await
            .get(&w.id)
            .cloned()
            .ok_or_else(missing)?;
        let slot = slot.lock_owned().await;
        slot.validate(w).await?;
        Ok(slot)
    }
    async fn process(&self, id: ProcessId) -> Result<Arc<Mutex<process::Tracked>>> {
        self.processes
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(missing)
    }
    async fn idle(&self, slot: &Slot) -> Result<()> {
        if let Some(id) = slot.active {
            let process = self.process(id).await?;
            let mut process = process.lock().await;
            if process.exit()?.is_none() || !process.gone(self).await? {
                return Err(isolation());
            }
        }
        Ok(())
    }
    /// Bind one private broker listener before an isolated launch.
    /// The daemon owns the returned listener and authenticates each client.
    #[cfg(unix)]
    pub async fn bind_broker(&self, w: &Workspace) -> Result<Arc<tokio::net::UnixListener>> {
        let mut slot = self.slot(w).await?;
        self.idle(&slot).await?;
        if slot.broker.upgrade().is_some() {
            return Err(isolation());
        }
        let socket = w.root.with_file_name("broker.sock");
        if fs::try_exists(&socket).await.map_err(io)? {
            fs::remove_file(&socket).await.map_err(io)?;
        }
        let listener = Arc::new(tokio::net::UnixListener::bind(socket).map_err(io)?);
        slot.broker = Arc::downgrade(&listener);
        Ok(listener)
    }
    async fn start(&self, slot: &mut Slot, cmd: CommandSpec) -> Result<SupervisedProcess> {
        self.idle(slot).await?;
        let w = &slot.workspace;
        let config = self.configs.get(&w.runtime).ok_or_else(isolation)?;
        #[cfg(unix)]
        let _broker = if w.kind == RuntimeKind::Native {
            None
        } else {
            Some(slot.broker.upgrade().ok_or_else(isolation)?)
        };
        let launch = launch::prepare(w, config, cmd, self.networks.get(&w.runtime)).await?;
        // Reserve registry access before spawning so cancellation cannot lose a child.
        let mut registry = self.processes.write().await;
        let (process, tracked) = process::start(launch, w.kind)?;
        registry.insert(process.id, Arc::new(Mutex::new(tracked)));
        slot.active = Some(process.id);
        Ok(process)
    }
    /// Compare the previous handle under the slot lock. Racing replacements
    /// cannot both pass, even if the new worker immediately exits.
    pub async fn restart(
        &self,
        w: &Workspace,
        previous: ProcessId,
        limit: u32,
        cmd: CommandSpec,
    ) -> Result<(Checkpoint, SupervisedProcess)> {
        let mut slot = self.slot(w).await?;
        if slot.active != Some(previous) || slot.restarts >= limit {
            return Err(isolation());
        }
        self.idle(&slot).await?;
        let checkpoint = git::checkpoint(&slot).await?;
        slot.restarts += 1;
        let child = self.start(&mut slot, cmd).await?;
        Ok((checkpoint, child))
    }
    /// Merge an exact reviewed tip into a trusted, clean integration checkout.
    /// Caller supplies operator-authorized review evidence, never worker text.
    pub async fn integrate(
        &self,
        w: &Workspace,
        target: &Path,
        reviewed: &CommitSha,
    ) -> Result<CommitSha> {
        let mut slot = self.slot(w).await?;
        self.idle(&slot).await?;
        let _integration = self.integration.lock().await;
        let sha = git::integrate(&slot, target, reviewed).await?;
        slot.integrated = Some(reviewed.clone());
        Ok(sha)
    }
}

#[async_trait]
impl RuntimeManager for Manager {
    async fn provision(&self, r: WorkspaceRequest) -> Result<Workspace> {
        let cfg = self.configs.get(&r.runtime).ok_or_else(isolation)?;
        launch::validate(cfg, &r)?;
        let slot = git::provision(&self.root, r, cfg.kind).await?;
        let w = slot.workspace.clone();
        self.slots
            .write()
            .await
            .insert(w.id, Arc::new(Mutex::new(slot)));
        Ok(w)
    }
    async fn spawn(&self, w: &Workspace, cmd: CommandSpec) -> Result<SupervisedProcess> {
        let mut slot = self.slot(w).await?;
        self.start(&mut slot, cmd).await
    }
    async fn wait(&self, id: ProcessId) -> Result<ExitReport> {
        let p = self.process(id).await?;
        loop {
            if let Some(exit) = p.lock().await.exit()? {
                return Ok(exit);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn terminate_tree(&self, id: ProcessId, grace: Duration) -> Result<TerminationReport> {
        let p = self.process(id).await?;
        let mut p = p.lock().await;
        p.terminate(self, grace).await
    }
    async fn reconcile(&self, identity: &ProcessIdentity) -> Result<ProcessLiveness> {
        process::reconcile(self, identity).await
    }
    async fn checkpoint(&self, w: &Workspace) -> Result<Checkpoint> {
        let slot = self.slot(w).await?;
        self.idle(&slot).await?;
        git::checkpoint(&slot).await
    }
    async fn capture_checkpoint(
        &self,
        w: &Workspace,
        task: TaskId,
        generation: u64,
    ) -> Result<CheckpointManifest> {
        let slot = self.slot(w).await?;
        self.idle(&slot).await?;
        #[cfg(unix)]
        return checkpoint::capture(&slot, &self.root, task, generation).await;
        #[cfg(not(unix))]
        {
            let _ = (task, generation);
            Err(RuntimeError::new(Unsupported, "checkpoint unsupported"))
        }
    }
    async fn restore_checkpoint(&self, w: &Workspace, m: &CheckpointManifest) -> Result<()> {
        let slot = self.slot(w).await?;
        self.idle(&slot).await?;
        #[cfg(unix)]
        return checkpoint::restore(&slot, &self.root, m).await;
        #[cfg(not(unix))]
        {
            let _ = m;
            Err(RuntimeError::new(Unsupported, "checkpoint unsupported"))
        }
    }
    async fn cleanup(&self, w: &Workspace, mode: CleanupMode) -> Result<CleanupReport> {
        let mut slot = self.slot(w).await?;
        self.idle(&slot).await?;
        let result = git::cleanup(&slot, mode).await?;
        slot.removed = true;
        self.slots.write().await.remove(&w.id);
        Ok(result)
    }
}

/// Read bounded diagnostic output (typically stderr), redacting only after
/// reassembly so chunk boundaries cannot split a credential. Protocol pipes
/// remain byte-exact and must never be logged directly.
pub async fn diagnostics(pipe: impl tokio::io::AsyncRead + Unpin, limit: usize) -> Result<String> {
    use tokio::io::AsyncReadExt;
    let mut bytes = Vec::new();
    pipe.take(limit.saturating_add(1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(io)?;
    if bytes.len() > limit {
        return Err(RuntimeError::new(Io, "diagnostic output exceeds limit"));
    }
    Ok(rookery_core::redact::redact(&String::from_utf8_lossy(&bytes)).into_owned())
}
