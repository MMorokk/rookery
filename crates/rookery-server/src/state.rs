//! Shared daemon state, configuration registry, and static adapter registry.

use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
};

use rookery_adapters::NativeAdapter;
use rookery_core::{
    config::{
        authorize, EffectivePolicy, MachineConfig, ProfileBinding, RuntimeConfig, RuntimeKind,
        WorkspaceManifest, SCHEMA_VERSION,
    },
    domain::{
        profile::{Profile, VerificationStatus},
        provider::HarnessKind,
    },
    ids::{LocalModelRef, PlanId, ProjectId, RouteId, RuntimeLabel, TeamName, WorkerId},
    planning::Debate,
    routing::{binding_digest, Status as RouteStatus},
    security::Evidence,
    timestamp::Timestamp,
    traits::{
        adapter::ProviderAdapter,
        store::{ProfileStore, Store},
        Clock, SystemClock,
    },
};
use rookery_runtime::Manager as RuntimeManagerImpl;
use rookery_store::SqliteStore;
use tokio::sync::{broadcast, Mutex, RwLock};

use crate::{auth::AuthManager, error::ServerError, events::EventBus};

/// Trusted daemon-held configuration and live verification evidence.
#[derive(Debug, Clone)]
pub struct DaemonConfigState {
    pub machine: MachineConfig,
    pub manifest: WorkspaceManifest,
    /// Trusted probe observations keyed by route ID.
    pub route_statuses: BTreeMap<RouteId, RouteStatus>,
    /// Defensive specialist calibration evidence.
    pub security_evidence: Vec<Evidence>,
}

impl Default for DaemonConfigState {
    fn default() -> Self {
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            RuntimeLabel::new("native-attended").expect("valid label"),
            RuntimeConfig {
                kind: RuntimeKind::Native,
                attended: true,
                image: None,
                engine: None,
                launcher: None,
                env_allowlist: Vec::new(),
            },
        );
        Self {
            machine: MachineConfig {
                schema_version: SCHEMA_VERSION,
                daemon: Default::default(),
                bindings: BTreeMap::new(),
                runtimes,
                local_models: BTreeMap::new(),
                model_routes: BTreeMap::new(),
                projects: BTreeMap::new(),
                account_pools: BTreeMap::new(),
            },
            manifest: WorkspaceManifest {
                schema_version: SCHEMA_VERSION,
                projects: BTreeMap::new(),
                teams: BTreeMap::new(),
            },
            route_statuses: BTreeMap::new(),
            security_evidence: Vec::new(),
        }
    }
}

impl DaemonConfigState {
    /// Resolve the authorized effective policy for `(project, team)`.
    pub fn authorize_team(
        &self,
        project: &ProjectId,
        team: &TeamName,
    ) -> Result<EffectivePolicy, ServerError> {
        authorize(&self.manifest, &self.machine, project, team).map_err(ServerError::from)
    }

    /// Return the current trusted verification status for a route, checking
    /// that its binding digest still matches the current machine configuration.
    pub fn route_verification(&self, id: &RouteId) -> VerificationStatus {
        let Some(status) = self.route_statuses.get(id) else {
            return VerificationStatus::Unverified;
        };
        if binding_digest(&self.machine, id).as_ref() == Some(&status.binding) {
            status.verification.clone()
        } else {
            VerificationStatus::Stale {
                since: Timestamp::now_utc(),
            }
        }
    }
}

/// Statically registered native provider adapters (spec 6.6).
pub struct AdapterRegistry {
    adapters: BTreeMap<HarnessKind, Arc<dyn ProviderAdapter>>,
}

impl AdapterRegistry {
    /// Build the default registry with native adapters for every [`HarnessKind`]
    /// and wire local model tags from the trusted machine configuration.
    pub fn from_machine(machine: &MachineConfig) -> Self {
        let local_models: Vec<(LocalModelRef, String)> = machine
            .local_models
            .iter()
            .map(|(k, v)| (k.clone(), v.model.clone()))
            .collect();
        let mut adapters: BTreeMap<HarnessKind, Arc<dyn ProviderAdapter>> = BTreeMap::new();
        for harness in HarnessKind::ALL {
            let mut adapter = NativeAdapter::new(harness);
            for (k, tag) in &local_models {
                adapter = adapter.with_local_model(k.clone(), tag.clone());
            }
            adapters.insert(harness, Arc::new(adapter));
        }
        Self { adapters }
    }

    /// Override a specific harness adapter (useful for tests).
    pub fn with_override(
        mut self,
        harness: HarnessKind,
        adapter: Arc<dyn ProviderAdapter>,
    ) -> Self {
        self.adapters.insert(harness, adapter);
        self
    }

    pub fn get(&self, harness: HarnessKind) -> Option<Arc<dyn ProviderAdapter>> {
        self.adapters.get(&harness).cloned()
    }
}

/// Trusted planning debates kept synchronized with the SQLite store.
#[derive(Default)]
pub struct PlanRegistry {
    pub debates: HashMap<PlanId, Debate>,
    pub leads: HashMap<PlanId, WorkerId>,
    pub constraints: HashMap<PlanId, Vec<String>>,
    pub planning_runs: HashMap<PlanId, (rookery_core::ids::RunId, bool)>,
}

/// Daemon construction options.
pub struct DaemonOptions {
    pub state_dir: PathBuf,
    pub machine: MachineConfig,
    pub manifest: WorkspaceManifest,
    pub clock: Option<Arc<dyn Clock>>,
    pub mcp_command: Option<PathBuf>,
    pub worker_api_url: Option<String>,
}

impl DaemonOptions {
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        let defaults = DaemonConfigState::default();
        Self {
            state_dir: state_dir.into(),
            machine: defaults.machine,
            manifest: defaults.manifest,
            clock: None,
            mcp_command: None,
            worker_api_url: None,
        }
    }
}

/// Core shared daemon state referenced by HTTP handlers, worker broker, and scheduler.
#[derive(Clone)]
pub struct DaemonState {
    pub store: Arc<SqliteStore>,
    pub runtime: Arc<RuntimeManagerImpl>,
    pub clock: Arc<dyn Clock>,
    pub auth: Arc<AuthManager>,
    pub events: Arc<EventBus>,
    pub config: Arc<RwLock<DaemonConfigState>>,
    pub adapters: Arc<RwLock<AdapterRegistry>>,
    pub plans: Arc<Mutex<PlanRegistry>>,
    pub scheduler: Arc<crate::scheduler::Scheduler>,
    pub state_dir: PathBuf,
    pub started_at: Timestamp,
    pub bind_addr: Arc<RwLock<String>>,
    pub worker_bind_addr: Arc<RwLock<Option<String>>>,
    pub mcp_command: Option<PathBuf>,
    pub shutdown_tx: broadcast::Sender<()>,
}

impl DaemonState {
    /// Open SQLite (acquiring the exclusive `daemon.lock`), initialize the
    /// runtime manager, mint the `0600` operator bearer token, seed profiles
    /// from machine bindings, and create the authoritative scheduler.
    pub async fn open(opts: DaemonOptions) -> Result<Self, ServerError> {
        let clock: Arc<dyn Clock> = opts.clock.unwrap_or_else(|| Arc::new(SystemClock));
        let started_at = clock.now();

        let store = Arc::new(SqliteStore::open(&opts.state_dir).await?);
        let auth = Arc::new(
            AuthManager::new(&opts.state_dir, Arc::clone(&clock))
                .await
                .map_err(|e| ServerError::internal(format!("failed to init auth: {e}")))?,
        );

        let runtime_root = opts.state_dir.join("runtimes");
        let runtime =
            Arc::new(RuntimeManagerImpl::new(&runtime_root, opts.machine.runtimes.clone()).await?);

        let store_dyn: Arc<dyn Store> = store.clone();
        let events = Arc::new(EventBus::new(store_dyn, Arc::clone(&clock)));

        let adapters = Arc::new(RwLock::new(AdapterRegistry::from_machine(&opts.machine)));
        let cfg_state = DaemonConfigState {
            machine: opts.machine.clone(),
            manifest: opts.manifest,
            route_statuses: BTreeMap::new(),
            security_evidence: Vec::new(),
        };
        let config = Arc::new(RwLock::new(cfg_state));
        let plans = Arc::new(Mutex::new(PlanRegistry::default()));

        // Seed profile records from trusted machine bindings when not yet persisted.
        seed_profiles_from_bindings(store.as_ref(), &opts.machine.bindings, started_at).await?;

        let (shutdown_tx, _) = broadcast::channel(8);
        let bind_addr = Arc::new(RwLock::new(opts.machine.daemon.bind.to_string()));
        let worker_bind_addr = Arc::new(RwLock::new(opts.worker_api_url));

        let health =
            Arc::new(crate::health::Registry::load(Arc::clone(&store), Arc::clone(&clock)).await?);
        for warning in unenforceable_caps(&opts.machine, &health.usage()) {
            tracing::warn!("{warning}");
        }
        let scheduler = Arc::new(crate::scheduler::Scheduler::new(
            Arc::clone(&store),
            Arc::clone(&runtime),
            Arc::clone(&clock),
            Arc::clone(&auth),
            Arc::clone(&events),
            Arc::clone(&config),
            Arc::clone(&adapters),
            Arc::clone(&plans),
            Arc::clone(&worker_bind_addr),
            opts.mcp_command.clone(),
            health,
            runtime_root.join("checkpoints"),
        ));

        Ok(Self {
            store,
            runtime,
            clock,
            auth,
            events,
            config,
            adapters,
            plans,
            scheduler,
            state_dir: opts.state_dir,
            started_at,
            bind_addr,
            worker_bind_addr,
            mcp_command: opts.mcp_command,
            shutdown_tx,
        })
    }

    /// Reconcile any persisted running processes and unacked messages after a
    /// daemon restart.
    pub async fn reconcile_on_startup(
        &self,
    ) -> Result<crate::scheduler::ReconcileReport, ServerError> {
        self.scheduler.reconcile_on_startup().await
    }

    /// Path to the `0600` operator bearer token file.
    pub fn token_path(&self) -> &Path {
        self.auth.token_path()
    }

    /// Record a trusted probe [`RouteStatus`] for a route ID (replaces any
    /// previous probe observation for that route).
    pub async fn set_route_status(&self, route: RouteId, status: RouteStatus) {
        let mut cfg = self.config.write().await;
        cfg.route_statuses.insert(route, status);
    }

    /// Record fresh defensive specialist calibration evidence.
    pub async fn add_security_evidence(&self, evidence: Evidence) {
        let mut cfg = self.config.write().await;
        cfg.security_evidence.push(evidence);
    }

    /// Register a custom adapter override (primarily for tests).
    pub async fn override_adapter(&self, harness: HarnessKind, adapter: Arc<dyn ProviderAdapter>) {
        let mut reg = self.adapters.write().await;
        let current = std::mem::replace(
            &mut *reg,
            AdapterRegistry {
                adapters: BTreeMap::new(),
            },
        );
        *reg = current.with_override(harness, adapter);
    }

    /// Refresh the native adapter registry whenever local models change.
    pub async fn refresh_adapters(&self) {
        let machine = self.config.read().await.machine.clone();
        let mut reg = self.adapters.write().await;
        *reg = AdapterRegistry::from_machine(&machine);
    }

    /// Request graceful daemon HTTP server shutdown.
    pub fn trigger_shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

async fn seed_profiles_from_bindings(
    store: &SqliteStore,
    bindings: &BTreeMap<rookery_core::ids::ProfileName, ProfileBinding>,
    now: Timestamp,
) -> Result<(), ServerError> {
    for (name, b) in bindings {
        if store.get_profile(name).await.is_ok() {
            continue;
        }
        let profile = Profile {
            name: name.clone(),
            provider: b.provider,
            harness: b.harness,
            runtime: b.runtime.clone(),
            account_ref: b.account_ref.clone(),
            local_model: b.model_ref.clone(),
            default_route: b.default_route.clone(),
            verification: VerificationStatus::Unverified,
            observed_identity: None,
            created_at: now,
            updated_at: now,
        };
        store.upsert_profile(&profile).await?;
    }
    Ok(())
}

/// Startup warnings for capped bindings whose account usage is unreported
/// (final review I3): no shipped harness reports it, so such a cap either
/// blocks its account for good or, with `allow_unknown_usage`, is never
/// enforced. Names profiles only, never an account reference or credential.
fn unenforceable_caps(
    machine: &MachineConfig,
    usage: &BTreeMap<rookery_core::ids::ProfileName, rookery_core::resilience::AccountUsage>,
) -> Vec<String> {
    machine
        .bindings
        .iter()
        .filter_map(|(profile, binding)| {
            let cap = binding.usage_cap?;
            if usage
                .get(profile)
                .is_some_and(|u| u.used_fraction.is_some())
            {
                return None;
            }
            Some(if cap.allow_unknown_usage {
                format!(
                    "usage_cap on profile {profile} is not enforced: its harness reports no \
                     account usage and allow_unknown_usage is set"
                )
            } else {
                format!(
                    "usage_cap on profile {profile} cannot be enforced: its harness reports no \
                     account usage, so the cap blocks the account until usage is reported \
                     (set allow_unknown_usage to run it unenforced)"
                )
            })
        })
        .collect()
}

#[cfg(test)]
mod cap_warning_tests {
    use super::*;
    use rookery_core::config::UsageCap;

    #[test]
    fn capped_bindings_without_reported_usage_are_warned_about() {
        let mut machine: MachineConfig =
            toml::from_str(include_str!("../../../config/machine.example.toml")).unwrap();
        let mut profiles = machine.bindings.keys().cloned();
        let blocked = profiles.next().unwrap();
        let unenforced = profiles.next().unwrap();
        let reported = profiles.next().unwrap();
        for b in machine.bindings.values_mut() {
            b.usage_cap = None;
        }
        for (p, allow) in [(&blocked, false), (&unenforced, true), (&reported, false)] {
            machine.bindings.get_mut(p).unwrap().usage_cap = Some(UsageCap {
                max_fraction: 0.5,
                allow_unknown_usage: allow,
            });
        }
        let usage = BTreeMap::from([(
            reported.clone(),
            rookery_core::resilience::AccountUsage {
                used_fraction: Some(0.1),
                observed_at: Timestamp::now_utc(),
            },
        )]);
        let warnings = unenforceable_caps(&machine, &usage);
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(warnings
            .iter()
            .any(|w| w.contains(&format!("profile {unenforced} is not enforced"))));
        assert!(warnings
            .iter()
            .any(|w| w.contains(&format!("profile {blocked} cannot be enforced"))));
        assert!(!warnings.iter().any(|w| w.contains(&reported.to_string())));
    }
}
