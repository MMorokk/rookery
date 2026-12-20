//! Single authoritative daemon scheduler.
//!
//! Coordinates task DAG execution, deterministic routing (Task 3), plan and
//! security-scope gates (Task 4), supervised workspaces and processes (Task 5),
//! native provider adapters (Task 6), durable reservations and messaging
//! (Task 2), bounded dynamic spawning, quota-exhaustion pauses, local compute
//! queueing with zero cloud fallback, and restart reconciliation.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures::StreamExt;
use rookery_core::{
    api::{
        operator::{ApprovalDecision, CleanupResponse, StopMode, StopReport},
        worker::{RequestWorkerRequest, RequestWorkerResponse},
    },
    config::{EffectivePolicy, ResolvedRole, RouteSelection, RuntimeKind},
    domain::{
        approval::{Approval, ApprovalState, ApprovalSubject},
        budget::{Provenance, Reservation, ReservationState, UsageRecord},
        catalog::ModelSelector,
        event::{EventKind, OutputStream},
        message::MessageState,
        profile::ObservedIdentity,
        provider::{Actor, BillingMode, ComplexityBand, DataPolicy, RiskLevel},
        run::{Run, RunMode, RunState},
        task::{Task, TaskState, WaitReason},
        worker::{RoleKind, Worker, WorkerState},
        StateMachine,
    },
    ids::{
        ApprovalId, CommitSha, ProcessId, ProviderRequestId, ReservationId, RoleName, RouteId,
        RunId, ScopeId, TaskId, WorkerId,
    },
    policy::{PolicyDecision, PolicyEngine},
    redact::redact,
    routing::{Requirements, Router as TaskRouter, Snapshot},
    security::Scope,
    timestamp::Timestamp,
    traits::{
        adapter::{
            AdapterEvent, AdapterEventStream, ApprovalResponse, DeliveryOutcome, FailureAction,
            FailureClass, LaunchRequest, McpServerSpec, MessageDelivery, PermissionMode,
            SessionControl, ShutdownMode, TurnInput, TurnOutcome, WorkerAssignment,
        },
        runtime::{
            BoundLauncher, CheckoutIsolation, CleanupMode, CommandSpec, ExitReport,
            ProcessIdentity, ProcessLauncher, ProcessLiveness, RuntimeError, RuntimeManager,
            SupervisedProcess, TerminationReport, Workspace, WorkspaceRequest,
        },
        store::{
            ApprovalStore, BudgetStore, MessageStore, PlanStore, ProcessRecord, ProcessRecordState,
            RunFilter, RunStore, RuntimeRecordStore, Store, StoreError, TaskStore, WorkerStore,
        },
        Clock,
    },
};
use rookery_runtime::Manager as RuntimeManagerImpl;
use rookery_store::SqliteStore;
use tokio::sync::{Mutex, RwLock};

#[derive(Clone)]
struct IdentityCapturingLauncher {
    inner: BoundLauncher,
    identity: Arc<std::sync::Mutex<Option<(ProcessId, ProcessIdentity)>>>,
}

#[async_trait]
impl ProcessLauncher for IdentityCapturingLauncher {
    async fn spawn(&self, cmd: CommandSpec) -> Result<SupervisedProcess, RuntimeError> {
        let process = self.inner.spawn(cmd).await?;
        *self.identity.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((process.id, process.identity.clone()));
        Ok(process)
    }
    async fn wait(&self, id: ProcessId) -> Result<ExitReport, RuntimeError> {
        self.inner.wait(id).await
    }
    async fn terminate(
        &self,
        id: ProcessId,
        grace: Duration,
    ) -> Result<TerminationReport, RuntimeError> {
        self.inner.terminate(id, grace).await
    }
}

use crate::{
    auth::{AuthManager, WorkerScope},
    error::ServerError,
    events::EventBus,
    mcp::{ENV_BROKER_SOCKET, ENV_CREDENTIAL_FILE, ENV_WORKER_URL},
    state::{AdapterRegistry, DaemonConfigState, PlanRegistry},
};

/// Result of startup reconciliation after a daemon restart.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub processes_checked: u32,
    pub processes_marked_exited: u32,
    pub process_mismatches: u32,
    pub runs_interrupted: u32,
    pub messages_requeued: u64,
}

struct LiveWorker {
    run_id: RunId,
    control: Arc<dyn SessionControl>,
    workspace: Workspace,
    process_record_id: ProcessId,
    reservations: Vec<ReservationId>,
    broker_task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(unix)]
    _broker_listener: Option<Arc<tokio::net::UnixListener>>,
}

/// Authoritative scheduler owning live worker supervision and resource dispatch.
pub struct Scheduler {
    store: Arc<SqliteStore>,
    runtime: Arc<RuntimeManagerImpl>,
    clock: Arc<dyn Clock>,
    auth: Arc<AuthManager>,
    events: Arc<EventBus>,
    config: Arc<RwLock<DaemonConfigState>>,
    adapters: Arc<RwLock<AdapterRegistry>>,
    plans: Arc<Mutex<PlanRegistry>>,
    worker_bind_addr: Arc<RwLock<Option<String>>>,
    mcp_command: Option<PathBuf>,

    dispatch_lock: Mutex<()>,
    live_workers: Mutex<HashMap<WorkerId, LiveWorker>>,
    run_policies: Mutex<HashMap<RunId, EffectivePolicy>>,
    paused_accounts: Mutex<HashSet<String>>,
    /// Optional non-secret environment additions injected into worker commands
    /// (for example `ROOKERY_FIXTURE` in deterministic fake-driver tests).
    worker_env: Mutex<BTreeMap<String, String>>,
    /// Tracked workspaces per run for safe cleanup after workers exit.
    run_workspaces: Mutex<HashMap<RunId, Vec<Workspace>>>,
    /// Pending provider approval requests keyed by `(worker_id, request_id)` -> `task_id`.
    pending_provider_approvals: Mutex<HashMap<(WorkerId, ProviderRequestId), TaskId>>,
}

impl Scheduler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: Arc<SqliteStore>,
        runtime: Arc<RuntimeManagerImpl>,
        clock: Arc<dyn Clock>,
        auth: Arc<AuthManager>,
        events: Arc<EventBus>,
        config: Arc<RwLock<DaemonConfigState>>,
        adapters: Arc<RwLock<AdapterRegistry>>,
        plans: Arc<Mutex<PlanRegistry>>,
        worker_bind_addr: Arc<RwLock<Option<String>>>,
        mcp_command: Option<PathBuf>,
    ) -> Self {
        Self {
            store,
            runtime,
            clock,
            auth,
            events,
            config,
            adapters,
            plans,
            worker_bind_addr,
            mcp_command,
            dispatch_lock: Mutex::new(()),
            live_workers: Mutex::new(HashMap::new()),
            run_policies: Mutex::new(HashMap::new()),
            paused_accounts: Mutex::new(HashSet::new()),
            worker_env: Mutex::new(BTreeMap::new()),
            run_workspaces: Mutex::new(HashMap::new()),
            pending_provider_approvals: Mutex::new(HashMap::new()),
        }
    }

    /// Set a non-secret environment variable passed into launched worker commands
    /// (when allowed by the runtime's `env_allowlist` or adapter env).
    pub async fn set_worker_env(&self, key: impl Into<String>, val: impl Into<String>) {
        self.worker_env.lock().await.insert(key.into(), val.into());
    }

    /// Clear extra worker environment variables.
    pub async fn clear_worker_env(&self) {
        self.worker_env.lock().await.clear();
    }

    /// Validate that a set of tasks forms a DAG with no cycles or missing deps.
    pub fn validate_task_dag(tasks: &[Task]) -> Result<(), ServerError> {
        let ids: HashSet<TaskId> = tasks.iter().map(|t| t.id).collect();
        let mut indegree: HashMap<TaskId, usize> = ids.iter().map(|&id| (id, 0)).collect();
        let mut adj: HashMap<TaskId, Vec<TaskId>> = HashMap::new();

        for task in tasks {
            for dep in &task.depends_on {
                if !ids.contains(dep) {
                    return Err(ServerError::bad_request(format!(
                        "task `{}` depends on unknown task `{dep}`",
                        task.id
                    )));
                }
                if *dep == task.id {
                    return Err(ServerError::bad_request(format!(
                        "task `{}` depends on itself (cycle)",
                        task.id
                    )));
                }
                *indegree.entry(task.id).or_insert(0) += 1;
                adj.entry(*dep).or_default().push(task.id);
            }
        }

        let mut queue: VecDeque<TaskId> = indegree
            .iter()
            .filter_map(|(&id, &deg)| (deg == 0).then_some(id))
            .collect();
        let mut visited = 0usize;
        while let Some(u) = queue.pop_front() {
            visited += 1;
            if let Some(neighbors) = adj.get(&u) {
                for &v in neighbors {
                    if let Some(deg) = indegree.get_mut(&v) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(v);
                        }
                    }
                }
            }
        }
        if visited != tasks.len() {
            return Err(ServerError::bad_request(
                "cyclic task dependency graph detected",
            ));
        }
        Ok(())
    }

    /// Start a newly inserted run: populate initial tasks, transition to
    /// `initial_state`, and kick off dispatch.
    pub async fn start_run(
        self: &Arc<Self>,
        run: Run,
        policy: EffectivePolicy,
        initial_state: RunState,
    ) -> Result<Run, ServerError> {
        let now = self.clock.now();
        self.run_policies
            .lock()
            .await
            .insert(run.id, policy.clone());

        if initial_state == RunState::Running {
            // Populate tasks from an approved/existing plan, or create a goal task.
            let mut tasks = Vec::new();
            if let Some(plan_id) = run.plan_id {
                let plan = self.store.get_plan(plan_id).await?;
                if plan.current_revision.0 > 0 {
                    let rev = self
                        .store
                        .get_revision(plan_id, plan.current_revision)
                        .await?;
                    let mut key_to_id = HashMap::new();
                    for pt in &rev.content.tasks {
                        key_to_id.insert(pt.key.clone(), TaskId::new());
                    }
                    for pt in &rev.content.tasks {
                        let depends_on = pt
                            .depends_on
                            .iter()
                            .filter_map(|k| key_to_id.get(k).copied())
                            .collect();
                        tasks.push(Task {
                            id: key_to_id[&pt.key],
                            run_id: run.id,
                            plan_task: Some(pt.key.clone()),
                            title: pt.title.clone(),
                            description: pt.description.clone(),
                            acceptance: pt.acceptance_checks.clone(),
                            complexity: pt.complexity,
                            risk: pt.risk,
                            family: pt.family.clone(),
                            required_capabilities: pt.required_capabilities.clone(),
                            depends_on,
                            state: TaskState::Queued,
                            assigned_worker: None,
                            route: None,
                            attempts: 0,
                            escalations: 0,
                            created_at: now,
                            updated_at: now,
                            generation: 0,
                        });
                    }
                }
            } else if let Some(goal) = &run.goal {
                tasks.push(Task {
                    id: TaskId::new(),
                    run_id: run.id,
                    plan_task: None,
                    title: goal.chars().take(120).collect(),
                    description: goal.clone(),
                    acceptance: Vec::new(),
                    complexity: ComplexityBand::Simple,
                    risk: RiskLevel::Low,
                    family: None,
                    required_capabilities: BTreeSet::new(),
                    depends_on: Vec::new(),
                    state: TaskState::Queued,
                    assigned_worker: None,
                    route: None,
                    attempts: 0,
                    escalations: 0,
                    created_at: now,
                    updated_at: now,
                    generation: 0,
                });
            }

            if !tasks.is_empty() {
                Self::validate_task_dag(&tasks)?;
                self.store.insert_tasks(&tasks).await?;
                for t in &tasks {
                    self.events
                        .emit(
                            Some(run.id),
                            Actor::Daemon,
                            EventKind::TaskCreated {
                                task_id: t.id,
                                title: t.title.clone(),
                            },
                        )
                        .await?;
                }
            }
        }

        let updated = self
            .store
            .transition_run(run.id, run.state, initial_state, now)
            .await?;
        self.events
            .emit(
                Some(run.id),
                Actor::Daemon,
                EventKind::RunStateChanged {
                    from: run.state,
                    to: initial_state,
                    reason: Some("run started".into()),
                },
            )
            .await?;

        if initial_state == RunState::Running {
            self.notify_run(run.id);
        }

        Ok(updated)
    }

    /// Trigger an asynchronous dispatch pass for `run_id`.
    pub fn notify_run(self: &Arc<Self>, run_id: RunId) {
        let sched = Arc::clone(self);
        tokio::spawn(async move {
            let _ = sched.dispatch_run(run_id).await;
        });
    }

    /// Trigger dispatch passes across all active `Running` runs (e.g. when a
    /// machine-wide local inference pool slot becomes free).
    pub async fn notify_all_active_runs(self: &Arc<Self>) {
        if let Ok(runs) = self
            .store
            .list_runs(&RunFilter {
                project: None,
                states: vec![RunState::Running],
                limit: None,
            })
            .await
        {
            for r in runs {
                self.notify_run(r.id);
            }
        }
    }

    /// Dispatch the coordinator or independent plan reviewer for a planning run.
    /// Capacity waits deliberately create no task, so this path cannot leak a
    /// planner into the normal writer queue.
    pub async fn dispatch_planner(
        self: &Arc<Self>,
        run_id: RunId,
        review: bool,
    ) -> Result<(), ServerError> {
        let _guard = self.dispatch_lock.lock().await;
        let run = self.store.get_run(run_id).await?;
        if run.state != RunState::Planning {
            return Ok(());
        }
        let plan_id = run
            .plan_id
            .ok_or_else(|| ServerError::conflict("planning run has no plan"))?;
        let policy = self.effective_policy_for_run(&run).await?;
        let (lead_id, constraints) = {
            let registry = self.plans.lock().await;
            (
                *registry
                    .leads
                    .get(&plan_id)
                    .ok_or_else(|| ServerError::conflict("planning lead is not registered"))?,
                registry
                    .constraints
                    .get(&plan_id)
                    .cloned()
                    .unwrap_or_default(),
            )
        };
        if self.store.list_workers(run_id).await?.iter().any(|worker| {
            !worker.state.is_terminal()
                && if review {
                    worker.role_kind == RoleKind::PlanReviewer
                } else {
                    worker.id == lead_id
                }
        }) {
            return Ok(());
        }
        let now = self.clock.now();
        let snapshot = self.build_routing_snapshot(run_id).await?;
        let mut role_name = policy
            .roles
            .iter()
            .find(|(_, role)| {
                role.kind
                    == if review {
                        RoleKind::PlanReviewer
                    } else {
                        RoleKind::Coordinator
                    }
            })
            .map(|(name, _)| name.clone());
        if review && role_name.is_none() {
            role_name = Some(RoleName::new("plan_reviewer").expect("valid static role name"));
        }
        let role_name = role_name
            .ok_or_else(|| ServerError::forbidden("required planning role is not authorized"))?;
        let mut route_policy = policy.clone();
        let worker_id = if review { WorkerId::new() } else { lead_id };
        if review {
            let dummy = planner_task(&run, now, "Review the current plan", String::new());
            let (lead_entry, qualified) = {
                let cfg = self.config.read().await;
                let router = TaskRouter::new(&cfg.machine, &policy, &snapshot, now);
                let reqs = Requirements {
                    local_only: policy.limits.data_policy == DataPolicy::LocalOnly,
                    input: 1024,
                    output: 512,
                    ..Default::default()
                };
                let lead = self.store.get_worker(lead_id).await?;
                let lead_route = lead
                    .route
                    .as_ref()
                    .ok_or_else(|| ServerError::conflict("planning lead has no stored route"))?;
                let lead_entry = router
                    .catalog()
                    .get(lead_route)
                    .cloned()
                    .ok_or_else(|| ServerError::conflict("coordinator route disappeared"))?;
                let configured_role =
                    policy
                        .roles
                        .get(&role_name)
                        .cloned()
                        .unwrap_or(ResolvedRole {
                            kind: RoleKind::PlanReviewer,
                            selection: RouteSelection::Auto {
                                candidates: policy.plan_review.candidate_routes.clone(),
                            },
                        });
                route_policy
                    .roles
                    .insert(role_name.clone(), configured_role);
                let reviewer_router = TaskRouter::new(&cfg.machine, &route_policy, &snapshot, now);
                let candidates = reviewer_router.select(&dummy, &role_name, &reqs);
                let qualified: Vec<_> = candidates
                    .decision
                    .candidates
                    .iter()
                    .filter(|candidate| candidate.eligible)
                    .filter_map(|candidate| {
                        reviewer_router.catalog().get(&candidate.route).cloned()
                    })
                    .collect();
                (lead_entry, qualified)
            };
            let qualified_refs: Vec<_> = qualified.iter().collect();
            let Some(chosen) = rookery_core::planning::independent_reviewer(
                &lead_entry,
                &qualified_refs,
                &policy.plan_review,
            ) else {
                return self
                    .planner_capacity_wait(run_id, "no independent qualified plan reviewer")
                    .await;
            };
            route_policy.roles.insert(
                role_name.clone(),
                ResolvedRole {
                    kind: RoleKind::PlanReviewer,
                    selection: RouteSelection::Auto {
                        candidates: vec![chosen.id.clone()],
                    },
                },
            );
        }
        let role = route_policy
            .roles
            .get(&role_name)
            .cloned()
            .ok_or_else(|| ServerError::forbidden("planning role is not authorized"))?;
        let mut task_text = if review {
            String::new()
        } else {
            let mut text = format!(
                "Create or revise the plan for this goal:\n{}",
                run.goal.as_deref().unwrap_or("")
            );
            if !constraints.is_empty() {
                text.push_str("\n\nConstraints:\n");
                for constraint in constraints {
                    text.push_str("- ");
                    text.push_str(&constraint);
                    text.push('\n');
                }
            }
            text.push_str("\nUse the plan tools and submit_plan to save the revision.");
            text
        };
        let dummy = planner_task(
            &run,
            now,
            if review { "Review plan" } else { "Plan run" },
            task_text.clone(),
        );
        let (proposal, ceiling, quota_window, entry) = {
            let cfg = self.config.read().await;
            let router = TaskRouter::new(&cfg.machine, &route_policy, &snapshot, now);
            let reqs = Requirements {
                local_only: policy.limits.data_policy == DataPolicy::LocalOnly,
                input: 1024,
                output: 512,
                ..Default::default()
            };
            let proposal = router.select(&dummy, &role_name, &reqs);
            let ceiling = router.ceiling();
            let quota = proposal
                .decision
                .selected
                .as_ref()
                .and_then(|id| router.quota_window(id));
            let entry = proposal
                .decision
                .selected
                .as_ref()
                .and_then(|id| router.catalog().get(id).cloned());
            (proposal, ceiling, quota, entry)
        };
        let Some(route) = proposal.decision.selected.clone() else {
            return self
                .planner_capacity_wait(run_id, &proposal.decision.reason)
                .await;
        };
        let entry =
            entry.ok_or_else(|| ServerError::conflict("selected planning route is missing"))?;
        let reservations = match self
            .store
            .reserve_route(
                &proposal.decision,
                &proposal.requests,
                &ceiling,
                quota_window.as_ref(),
                now,
            )
            .await
        {
            Ok(value) => value,
            Err(StoreError::CapacityExceeded(reason)) => {
                return self.planner_capacity_wait(run_id, &reason).await
            }
            Err(error) => return Err(ServerError::from(error)),
        };
        let reservation_ids: Vec<_> = reservations
            .iter()
            .map(|reservation| reservation.id)
            .collect();
        let saved_debate = if review {
            let mut registry = self.plans.lock().await;
            let debate = registry
                .debates
                .get_mut(&plan_id)
                .ok_or_else(|| ServerError::conflict("plan debate is not registered"))?;
            let saved = debate.clone();
            let input = match debate.begin(
                Some(worker_id),
                &policy,
                policy.limits.max_estimated_api_usd_micros,
                now,
            ) {
                Ok(input) => serde_json::to_string(&input)
                    .map_err(|error| ServerError::internal(error.to_string()))?,
                Err(error) => {
                    self.release_reservations(&reservation_ids).await;
                    return Err(ServerError::conflict(error));
                }
            };
            task_text = format!("Independently review this plan revision.\n\n{input}");
            Some((saved, debate.plan().clone()))
        } else {
            None
        };
        if review {
            let mut plan = self.store.get_plan(plan_id).await?;
            let expected = plan.state;
            if let Some((_, reviewing_plan)) = &saved_debate {
                plan = reviewing_plan.clone();
            }
            if let Err(error) = self.store.update_plan(&plan, expected).await {
                if let Some((saved, _)) = saved_debate.clone() {
                    self.plans.lock().await.debates.insert(plan_id, saved);
                }
                self.release_reservations(&reservation_ids).await;
                return Err(ServerError::from(error));
            }
        }
        let mut assigned = dummy;
        assigned.description = task_text;
        self.store
            .insert_tasks(std::slice::from_ref(&assigned))
            .await?;
        assigned.state = TaskState::Assigned;
        assigned.route = Some(route);
        assigned.attempts = 1;
        self.store.update_task(&assigned, TaskState::Queued).await?;
        if let Err(error) = self
            .launch_worker_for_task_with_id(
                &run,
                &policy,
                assigned.clone(),
                role_name,
                role.kind,
                entry,
                reservation_ids.clone(),
                Some(worker_id),
            )
            .await
        {
            self.release_reservations(&reservation_ids).await;
            let _ = self
                .store
                .transition_task(
                    assigned.id,
                    TaskState::Assigned,
                    TaskState::Failed,
                    self.clock.now(),
                )
                .await;
            if let Some((saved, _)) = saved_debate {
                if let Ok(mut plan) = self.store.get_plan(plan_id).await {
                    let expected = plan.state;
                    plan.state = saved.plan().state;
                    plan.review_rounds = saved.plan().review_rounds;
                    plan.updated_at = saved.plan().updated_at;
                    let _ = self.store.update_plan(&plan, expected).await;
                }
                self.plans.lock().await.debates.insert(plan_id, saved);
            }
            let _ = self
                .events
                .emit(
                    Some(run_id),
                    Actor::Daemon,
                    EventKind::Diagnostic {
                        level: "error".into(),
                        message: redact(&format!(
                            "failed to launch planning worker: {}",
                            error.message
                        ))
                        .into_owned(),
                    },
                )
                .await;
        }
        Ok(())
    }

    async fn planner_capacity_wait(&self, run_id: RunId, reason: &str) -> Result<(), ServerError> {
        let _ = self
            .events
            .emit(
                Some(run_id),
                Actor::Daemon,
                EventKind::Diagnostic {
                    level: "info".into(),
                    message: redact(&format!("planning worker queued: {reason}")).into_owned(),
                },
            )
            .await;
        Ok(())
    }

    /// Run one authoritative scheduling pass for `run_id`.
    pub async fn dispatch_run(self: &Arc<Self>, run_id: RunId) -> Result<(), ServerError> {
        let _guard = self.dispatch_lock.lock().await;

        let run = self.store.get_run(run_id).await?;
        if run.state != RunState::Running {
            return Ok(());
        }

        let policy = self.effective_policy_for_run(&run).await?;

        // 1. Check cybersecurity scope validity before dispatching any work.
        if run.mode == RunMode::Cybersecurity {
            let Some(scope_ref) = &run.scope else {
                self.pause_run_internal(run_id, "missing approved cybersecurity scope")
                    .await?;
                return Ok(());
            };
            let store_dyn: Arc<dyn Store> = self.store.clone();
            let scope_ok = Scope::restore(store_dyn.as_ref(), scope_ref.scope_id, self.clock.now())
                .await
                .is_ok_and(|s| {
                    s.show().revision == scope_ref.revision
                        && s.show().is_active_at(self.clock.now())
                });
            if !scope_ok {
                self.pause_run_internal(run_id, "cybersecurity scope revoked, changed, or expired")
                    .await?;
                return Ok(());
            }
        }

        // 2. Check plan approval gate before dispatching writers.
        let writers_permitted = self.check_plan_permits_writers(&run).await?;

        // 3. Load tasks and check completion.
        let tasks = self.store.list_tasks(run_id).await?;
        if tasks.is_empty() {
            return Ok(());
        }
        if tasks.iter().all(|t| t.state.is_terminal()) {
            let final_state = if tasks.iter().any(|t| t.state == TaskState::Failed) {
                RunState::Failed
            } else {
                RunState::Completed
            };
            let now = self.clock.now();
            if self
                .store
                .transition_run(run_id, RunState::Running, final_state, now)
                .await
                .is_ok()
            {
                let _ = self
                    .events
                    .emit(
                        Some(run_id),
                        Actor::Daemon,
                        EventKind::RunStateChanged {
                            from: RunState::Running,
                            to: final_state,
                            reason: Some("all tasks reached terminal state".into()),
                        },
                    )
                    .await;
            }
            return Ok(());
        }

        // A failed prerequisite can never become complete. Propagate that
        // failure through the DAG instead of leaving descendants queued forever.
        let failed_ids: HashSet<_> = tasks
            .iter()
            .filter(|t| matches!(t.state, TaskState::Failed | TaskState::Canceled))
            .map(|t| t.id)
            .collect();
        if !failed_ids.is_empty() {
            let mut changed = false;
            for task in &tasks {
                if matches!(task.state, TaskState::Queued | TaskState::Waiting(_))
                    && task.depends_on.iter().any(|id| failed_ids.contains(id))
                {
                    self.store
                        .transition_task(task.id, task.state, TaskState::Failed, self.clock.now())
                        .await?;
                    changed = true;
                }
            }
            if changed {
                self.notify_run(run_id);
                return Ok(());
            }
        }

        let completed_ids: HashSet<TaskId> = tasks
            .iter()
            .filter(|t| t.state == TaskState::Complete)
            .map(|t| t.id)
            .collect();

        // Pick an authorized role for dispatching tasks.
        let Some((default_role_name, default_role)) = policy
            .roles
            .iter()
            .find(|(_, r)| r.kind.is_writer())
            .or_else(|| policy.roles.iter().next())
        else {
            return Ok(());
        };
        let default_role_name = default_role_name.clone();
        let default_role_kind = default_role.kind;

        for task in tasks {
            let eligible_state = matches!(
                task.state,
                TaskState::Queued | TaskState::Waiting(WaitReason::LocalCompute)
            );
            if !eligible_state {
                continue;
            }
            // Dependencies must all be Complete.
            if !task.depends_on.iter().all(|d| completed_ids.contains(d)) {
                continue;
            }
            // Block writers when plan is unapproved or approval is stale.
            if default_role_kind.is_writer() && !writers_permitted {
                if task.state != TaskState::Waiting(WaitReason::Approval) {
                    let prev = task.state;
                    let _ = self
                        .store
                        .transition_task(
                            task.id,
                            prev,
                            TaskState::Waiting(WaitReason::Approval),
                            self.clock.now(),
                        )
                        .await;
                    let _ = self
                        .events
                        .emit(
                            Some(run_id),
                            Actor::Daemon,
                            EventKind::TaskStateChanged {
                                task_id: task.id,
                                from: prev,
                                to: TaskState::Waiting(WaitReason::Approval),
                                reason: Some(
                                    "writers blocked until current plan revision digest is approved"
                                        .into(),
                                ),
                            },
                        )
                        .await;
                }
                continue;
            }

            // Prepare a synthetic Queued view for Router::select when waking from LocalCompute.
            let mut routable_task = task.clone();
            routable_task.state = TaskState::Queued;

            let now = self.clock.now();
            let snapshot = self.build_routing_snapshot(run_id).await?;

            let (proposal, ceiling, quota_window, route_entry) = {
                let cfg = self.config.read().await;
                let router = TaskRouter::new(&cfg.machine, &policy, &snapshot, now);
                let reqs = Requirements {
                    local_only: policy.limits.data_policy == DataPolicy::LocalOnly,
                    input: 1024,
                    output: 512,
                    ..Default::default()
                };
                let proposal = router.select(&routable_task, &default_role_name, &reqs);
                let ceiling = router.ceiling();
                let qw = proposal
                    .decision
                    .selected
                    .as_ref()
                    .and_then(|r| router.quota_window(r));
                let entry = proposal
                    .decision
                    .selected
                    .as_ref()
                    .and_then(|r| router.catalog().get(r).cloned());
                (proposal, ceiling, qw, entry)
            };

            let Some(selected_route) = proposal.decision.selected.clone() else {
                // Check if blocked specifically on local inference pool saturation!
                let local_saturated = proposal.decision.candidates.iter().any(|c| {
                    c.rejected_reason
                        .as_deref()
                        .is_some_and(|r| r.contains("local model pool"))
                });
                let worker_saturated = proposal.decision.candidates.iter().any(|c| {
                    c.rejected_reason
                        .as_deref()
                        .is_some_and(|r| r.contains("worker slots"))
                });
                let quota_exhausted = proposal.decision.candidates.iter().any(|c| {
                    c.rejected_reason
                        .as_deref()
                        .is_some_and(|r| r.contains("quota exhausted"))
                });

                let _ = self.store.record_route_decision(&proposal.decision).await;

                if local_saturated {
                    if task.state != TaskState::Waiting(WaitReason::LocalCompute) {
                        let _ = self
                            .store
                            .transition_task(
                                task.id,
                                task.state,
                                TaskState::Waiting(WaitReason::LocalCompute),
                                now,
                            )
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id: task.id,
                                    from: task.state,
                                    to: TaskState::Waiting(WaitReason::LocalCompute),
                                    reason: Some(
                                        "local inference pool saturated; queued with no cloud fallback"
                                            .into(),
                                    ),
                                },
                            )
                            .await;
                    }
                } else if quota_exhausted {
                    if task.state != TaskState::Waiting(WaitReason::Quota) {
                        let _ = self
                            .store
                            .transition_task(
                                task.id,
                                task.state,
                                TaskState::Waiting(WaitReason::Quota),
                                now,
                            )
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id: task.id,
                                    from: task.state,
                                    to: TaskState::Waiting(WaitReason::Quota),
                                    reason: Some(
                                        "account quota exhausted; paused without fallback".into(),
                                    ),
                                },
                            )
                            .await;
                    }
                } else if !worker_saturated {
                    let _ = self
                        .events
                        .emit(
                            Some(run_id),
                            Actor::Daemon,
                            EventKind::Diagnostic {
                                level: "warn".into(),
                                message: redact(&format!(
                                    "task {} has no qualified route: {}",
                                    task.id, proposal.decision.reason
                                ))
                                .into_owned(),
                            },
                        )
                        .await;
                }
                continue;
            };

            let Some(entry) = route_entry else {
                continue;
            };

            // Check if the route's account is currently quota/auth paused — never rotate accounts.
            let account_key = self.account_key_for_profile(&entry.profile).await;
            if self.paused_accounts.lock().await.contains(&account_key) {
                if task.state != TaskState::Waiting(WaitReason::Quota) {
                    let _ = self
                        .store
                        .transition_task(
                            task.id,
                            task.state,
                            TaskState::Waiting(WaitReason::Quota),
                            now,
                        )
                        .await;
                    let _ = self
                        .events
                        .emit(
                            Some(run_id),
                            Actor::Daemon,
                            EventKind::TaskStateChanged {
                                task_id: task.id,
                                from: task.state,
                                to: TaskState::Waiting(WaitReason::Quota),
                                reason: Some("account paused due to quota/auth limit".into()),
                            },
                        )
                        .await;
                }
                continue;
            }

            // Atomically record route decision and hold all required reservations.
            let reservations = match self
                .store
                .reserve_route(
                    &proposal.decision,
                    &proposal.requests,
                    &ceiling,
                    quota_window.as_ref(),
                    now,
                )
                .await
            {
                Ok(holds) => holds,
                Err(StoreError::CapacityExceeded(msg)) => {
                    if msg.contains("local model pool")
                        && task.state != TaskState::Waiting(WaitReason::LocalCompute)
                    {
                        let _ = self
                            .store
                            .transition_task(
                                task.id,
                                task.state,
                                TaskState::Waiting(WaitReason::LocalCompute),
                                now,
                            )
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id: task.id,
                                    from: task.state,
                                    to: TaskState::Waiting(WaitReason::LocalCompute),
                                    reason: Some(msg),
                                },
                            )
                            .await;
                    }
                    continue;
                }
                Err(e) => return Err(ServerError::from(e)),
            };

            let res_ids: Vec<ReservationId> = reservations.iter().map(|r| r.id).collect();

            let _ = self
                .events
                .emit(
                    Some(run_id),
                    Actor::Daemon,
                    EventKind::RouteSelected {
                        task_id: task.id,
                        route: selected_route.clone(),
                        reason: proposal.decision.reason.clone(),
                    },
                )
                .await;

            // Transition task -> Assigned (if Waiting(LocalCompute), first back to Queued -> Assigned).
            let mut assigned_task = task.clone();
            if assigned_task.state == TaskState::Waiting(WaitReason::LocalCompute) {
                assigned_task = self
                    .store
                    .transition_task(
                        task.id,
                        TaskState::Waiting(WaitReason::LocalCompute),
                        TaskState::Queued,
                        now,
                    )
                    .await?;
            }
            assigned_task.state = TaskState::Assigned;
            assigned_task.route = Some(selected_route.clone());
            assigned_task.attempts = assigned_task.attempts.saturating_add(1);
            assigned_task.updated_at = now;
            if let Err(e) = self
                .store
                .update_task(&assigned_task, TaskState::Queued)
                .await
            {
                self.release_reservations(&res_ids).await;
                return Err(ServerError::from(e));
            }

            if let Err(err) = self
                .launch_worker_for_task(
                    &run,
                    &policy,
                    assigned_task,
                    default_role_name.clone(),
                    default_role_kind,
                    entry,
                    res_ids.clone(),
                )
                .await
            {
                self.release_reservations(&res_ids).await;
                let _ = self
                    .events
                    .emit(
                        Some(run_id),
                        Actor::Daemon,
                        EventKind::Diagnostic {
                            level: "error".into(),
                            message: redact(&format!(
                                "failed to launch worker for task {}: {}",
                                task.id, err.message
                            ))
                            .into_owned(),
                        },
                    )
                    .await;
                let _ = self
                    .store
                    .transition_task(
                        task.id,
                        TaskState::Assigned,
                        TaskState::Failed,
                        self.clock.now(),
                    )
                    .await;
                self.notify_run(run_id);
            }
        }

        Ok(())
    }

    /// Handle `request_worker(role, profile, task)` from a coordinator/lead.
    pub async fn handle_worker_request(
        self: &Arc<Self>,
        caller: &WorkerScope,
        req: RequestWorkerRequest,
    ) -> Result<RequestWorkerResponse, ServerError> {
        let _guard = self.dispatch_lock.lock().await;
        let run = self.store.get_run(caller.run_id).await?;
        if run.state != RunState::Running {
            return Ok(RequestWorkerResponse::Denied {
                reason: format!("run is in state `{:?}`, not running", run.state),
            });
        }
        let policy = self.effective_policy_for_run(&run).await?;
        let Some(resolved_role) = policy.roles.get(&req.role).cloned() else {
            return Ok(RequestWorkerResponse::Denied {
                reason: format!(
                    "role `{}` is not defined in the authorized team preset",
                    req.role
                ),
            });
        };

        // Check requested profile against policy if supplied.
        let cfg_snapshot = self.config.read().await.clone();
        let engine = PolicyEngine::new(&policy, &cfg_snapshot.machine);
        if let Some(ref prof) = req.profile {
            match engine.check_profile(prof) {
                PolicyDecision::Allow => {}
                PolicyDecision::Deny(reason) => {
                    let _ = self
                        .events
                        .emit(
                            Some(run.id),
                            Actor::Worker(caller.worker_id),
                            EventKind::PolicyDenied {
                                code: reason.code,
                                message: reason.message.clone(),
                            },
                        )
                        .await;
                    return Ok(RequestWorkerResponse::Denied {
                        reason: reason.message,
                    });
                }
                PolicyDecision::RequireApproval { reason } => {
                    let approval = Approval {
                        id: ApprovalId::new(),
                        run_id: Some(run.id),
                        subject: ApprovalSubject::Operation {
                            task_id: None,
                            operation: "request_worker".into(),
                            detail: redact(&reason).into_owned(),
                        },
                        state: ApprovalState::Pending,
                        requested_at: self.clock.now(),
                        resolved_by: None,
                        resolved_at: None,
                        reason: None,
                    };
                    self.store.insert_approval(&approval).await?;
                    return Ok(RequestWorkerResponse::ApprovalRequired {
                        approval_id: approval.id,
                    });
                }
            }
        }

        // Check active worker count against max_agents.
        let workers = self.store.list_workers(run.id).await?;
        let active_count = workers.iter().filter(|w| !w.state.is_terminal()).count() as u32;
        if let PolicyDecision::Deny(reason) = engine.check_spawn(active_count) {
            let _ = self
                .events
                .emit(
                    Some(run.id),
                    Actor::Worker(caller.worker_id),
                    EventKind::PolicyDenied {
                        code: reason.code,
                        message: reason.message.clone(),
                    },
                )
                .await;
            return Ok(RequestWorkerResponse::Denied {
                reason: reason.message,
            });
        }

        // Check plan gate if role is a writer.
        if resolved_role.kind.is_writer() && !self.check_plan_permits_writers(&run).await? {
            return Ok(RequestWorkerResponse::Denied {
                reason: "writers blocked until current plan revision digest is approved".into(),
            });
        }

        let now = self.clock.now();
        let new_task = Task {
            id: TaskId::new(),
            run_id: run.id,
            plan_task: None,
            title: redact(&req.task).chars().take(120).collect(),
            description: redact(&req.task).into_owned(),
            acceptance: Vec::new(),
            complexity: ComplexityBand::Simple,
            risk: RiskLevel::Low,
            family: None,
            required_capabilities: BTreeSet::new(),
            depends_on: Vec::new(),
            state: TaskState::Queued,
            assigned_worker: None,
            route: None,
            attempts: 0,
            escalations: 0,
            created_at: now,
            updated_at: now,
            generation: 0,
        };

        let snapshot = self.build_routing_snapshot(run.id).await?;
        let router = TaskRouter::new(&cfg_snapshot.machine, &policy, &snapshot, now);
        let pin = req.profile.as_ref().and_then(|prof| {
            cfg_snapshot
                .machine
                .bindings
                .get(prof)
                .and_then(|b| b.default_route.clone())
        });
        let reqs = Requirements {
            pin,
            local_only: policy.limits.data_policy == DataPolicy::LocalOnly,
            input: 1024,
            output: 512,
            ..Default::default()
        };
        let proposal = router.select(&new_task, &req.role, &reqs);
        let Some(selected_route) = proposal.decision.selected.clone() else {
            return Ok(RequestWorkerResponse::Queued {
                reason: proposal.decision.reason,
            });
        };
        let Some(entry) = router.catalog().get(&selected_route).cloned() else {
            return Ok(RequestWorkerResponse::Denied {
                reason: "selected route missing from catalog".into(),
            });
        };

        // Insert task and reserve slot atomically.
        self.store
            .insert_tasks(std::slice::from_ref(&new_task))
            .await?;
        let holds = match self
            .store
            .reserve_route(
                &proposal.decision,
                &proposal.requests,
                &router.ceiling(),
                router.quota_window(&selected_route).as_ref(),
                now,
            )
            .await
        {
            Ok(h) => h,
            Err(StoreError::CapacityExceeded(reason)) => {
                return Ok(RequestWorkerResponse::Queued { reason });
            }
            Err(e) => return Err(ServerError::from(e)),
        };
        let res_ids: Vec<ReservationId> = holds.iter().map(|r| r.id).collect();

        let mut assigned_task = new_task.clone();
        assigned_task.state = TaskState::Assigned;
        assigned_task.route = Some(selected_route);
        assigned_task.attempts = 1;
        self.store
            .update_task(&assigned_task, TaskState::Queued)
            .await?;

        match self
            .launch_worker_for_task(
                &run,
                &policy,
                assigned_task,
                req.role,
                resolved_role.kind,
                entry,
                res_ids.clone(),
            )
            .await
        {
            Ok(worker_id) => Ok(RequestWorkerResponse::Spawned {
                worker_id,
                task_id: new_task.id,
            }),
            Err(err) => {
                self.release_reservations(&res_ids).await;
                let _ = self
                    .store
                    .transition_task(
                        new_task.id,
                        TaskState::Assigned,
                        TaskState::Failed,
                        self.clock.now(),
                    )
                    .await;
                Ok(RequestWorkerResponse::Denied {
                    reason: err.message,
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn launch_worker_for_task(
        self: &Arc<Self>,
        run: &Run,
        policy: &EffectivePolicy,
        task: Task,
        role: RoleName,
        role_kind: RoleKind,
        entry: rookery_core::domain::catalog::RouteEntry,
        reservations: Vec<ReservationId>,
    ) -> Result<WorkerId, ServerError> {
        self.launch_worker_for_task_with_id(
            run,
            policy,
            task,
            role,
            role_kind,
            entry,
            reservations,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn launch_worker_for_task_with_id(
        self: &Arc<Self>,
        run: &Run,
        policy: &EffectivePolicy,
        mut task: Task,
        role: RoleName,
        role_kind: RoleKind,
        entry: rookery_core::domain::catalog::RouteEntry,
        reservations: Vec<ReservationId>,
        assigned_worker_id: Option<WorkerId>,
    ) -> Result<WorkerId, ServerError> {
        let now = self.clock.now();
        let worker_id = assigned_worker_id.unwrap_or_default();

        let (binding, runtime_cfg, local_endpoint, executable) = {
            let cfg = self.config.read().await;
            let binding = cfg
                .machine
                .bindings
                .get(&entry.profile)
                .cloned()
                .ok_or_else(|| {
                    ServerError::invalid_config(format!(
                        "missing machine binding for profile `{}`",
                        entry.profile
                    ))
                })?;
            let runtime_cfg = cfg
                .machine
                .runtimes
                .get(&binding.runtime)
                .cloned()
                .ok_or_else(|| {
                    ServerError::invalid_config(format!(
                        "missing runtime `{}` in machine config",
                        binding.runtime
                    ))
                })?;
            let local_endpoint = match &entry.model {
                ModelSelector::Local { model_ref } => cfg
                    .machine
                    .local_models
                    .get(model_ref)
                    .map(|lm| lm.endpoint.clone()),
                ModelSelector::Provider { .. } => None,
            };
            let executable = binding.executable.clone().ok_or_else(|| {
                ServerError::invalid_config(format!(
                    "profile `{}` has no configured absolute executable path",
                    entry.profile
                ))
            })?;
            (binding, runtime_cfg, local_endpoint, executable)
        };

        let repo_path = policy.limits.repository.clone().ok_or_else(|| {
            ServerError::invalid_config(format!(
                "project `{}` has no configured local repository path",
                run.project
            ))
        })?;
        let base_commit = match &run.base_commit {
            Some(sha) => sha.clone(),
            None => resolve_git_head_sha(&repo_path).await?,
        };

        let is_writer = role_kind.is_writer();
        let isolation = if runtime_cfg.kind == RuntimeKind::Native {
            CheckoutIsolation::Worktree
        } else {
            CheckoutIsolation::Clone
        };
        // Native runtimes cannot enforce OS-level read-only bind mounts;
        // rookery-runtime requires `read_only: false` + a branch for Native
        // attended checkouts while the harness still receives `PermissionMode::ReadOnly`.
        let workspace_read_only = runtime_cfg.kind != RuntimeKind::Native && !is_writer;
        let branch = if !workspace_read_only {
            Some(format!(
                "rookery/{}-{}",
                short_id(&task.id.to_string()),
                task.attempts
            ))
        } else {
            None
        };

        let workspace = self
            .runtime
            .provision(WorkspaceRequest {
                run_id: run.id,
                worker_id,
                runtime: binding.runtime.clone(),
                repository: repo_path,
                base_commit,
                branch,
                isolation,
                read_only: workspace_read_only,
            })
            .await?;
        self.store.upsert_workspace(&workspace).await?;
        self.run_workspaces
            .lock()
            .await
            .entry(run.id)
            .or_default()
            .push(workspace.clone());

        // Provision short-lived worker credential inside workspace.config_dir.
        let cred_host_path = workspace.config_dir.join("mcp.cap");
        let cred_guest_path = if workspace.kind == RuntimeKind::Native {
            cred_host_path.clone()
        } else {
            PathBuf::from("/worker/mcp.cap")
        };
        let scope = WorkerScope {
            run_id: run.id,
            worker_id,
            task_id: Some(task.id),
            plan_id: run.plan_id,
            role: role.clone(),
            role_kind,
            profile: entry.profile.clone(),
            route: Some(entry.id.clone()),
        };
        self.auth
            .issue_worker_credential(scope, Some(cred_host_path), None)
            .await
            .map_err(|e| {
                ServerError::internal(format!("failed to provision worker credential: {e}"))
            })?;

        // For non-Native runtimes, bind the private Unix domain socket broker.
        #[cfg(unix)]
        let (broker_listener, broker_task) = if workspace.kind != RuntimeKind::Native {
            let listener = self.runtime.bind_broker(&workspace).await?;
            // Serve the worker API over the private socket.
            let daemon_state = self.daemon_state_snapshot();
            let handle = crate::worker_api::spawn_unix_broker(
                daemon_state,
                worker_id,
                Arc::clone(&listener),
            );
            (Some(listener), Some(handle))
        } else {
            (None, None)
        };
        #[cfg(not(unix))]
        let broker_task: Option<tokio::task::JoinHandle<()>> = None;

        let mut env = self.worker_env.lock().await.clone();
        env.insert(
            ENV_CREDENTIAL_FILE.to_owned(),
            cred_guest_path.display().to_string(),
        );
        if workspace.kind != RuntimeKind::Native {
            env.insert(ENV_BROKER_SOCKET.to_owned(), "/run/rookery.sock".to_owned());
        } else if let Some(url) = self.worker_bind_addr.read().await.clone() {
            env.insert(ENV_WORKER_URL.to_owned(), url);
        }

        let mcp = self.mcp_command.as_ref().map(|cmd| McpServerSpec {
            command: cmd.clone(),
            args: vec![
                "mcp".into(),
                "serve".into(),
                "--transport".into(),
                "stdio".into(),
            ],
            credential_file: cred_guest_path,
        });

        let assignment = WorkerAssignment {
            run_id: run.id,
            worker_id,
            task_id: Some(task.id),
            role: role.clone(),
            role_kind,
            profile: entry.profile.clone(),
            provider: entry.provider,
            harness: entry.harness,
            route: entry.id.clone(),
            model: entry.model.clone(),
            account_ref: binding.account_ref.clone(),
            local_endpoint,
            executable,
            workspace: workspace.clone(),
            permission_mode: if is_writer {
                PermissionMode::WorkspaceWrite
            } else {
                PermissionMode::ReadOnly
            },
            mcp,
            env,
        };

        let worker = Worker {
            id: worker_id,
            run_id: run.id,
            role: role.clone(),
            role_kind,
            profile: entry.profile.clone(),
            route: Some(entry.id.clone()),
            provider: entry.provider,
            harness: entry.harness,
            task_id: Some(task.id),
            state: WorkerState::Starting,
            session_id: None,
            workspace: Some(workspace.id),
            process: None,
            restarts: task.attempts.saturating_sub(1),
            observed_identity: None,
            last_activity: Some(now),
            created_at: now,
            updated_at: now,
        };
        self.store.insert_worker(&worker).await?;

        let adapter = self
            .adapters
            .read()
            .await
            .get(entry.harness)
            .ok_or_else(|| {
                ServerError::dependency_unavailable(format!(
                    "no adapter registered for harness {}",
                    entry.harness
                ))
            })?;

        let captured_process = Arc::new(std::sync::Mutex::new(None));
        let launcher: Arc<dyn ProcessLauncher> = Arc::new(IdentityCapturingLauncher {
            inner: BoundLauncher::new(
                Arc::clone(&self.runtime) as Arc<dyn RuntimeManager>,
                workspace.clone(),
            ),
            identity: Arc::clone(&captured_process),
        });

        let session = match adapter
            .start(
                LaunchRequest {
                    assignment,
                    resume: None,
                },
                launcher,
            )
            .await
        {
            Ok(s) => s,
            Err(err) => {
                let mut failed_w = worker.clone();
                failed_w.state = WorkerState::Failed;
                failed_w.updated_at = self.clock.now();
                let _ = self
                    .store
                    .update_worker(&failed_w, WorkerState::Starting)
                    .await;
                self.auth.revoke_worker(worker_id).await;
                if let Some(h) = broker_task {
                    h.abort();
                }
                return Err(ServerError::from(err));
            }
        };

        // Serial harnesses create a child on submit_turn, while persistent
        // protocols start one during the handshake. Events are buffered by
        // AgentSession until the worker record is durable.
        use rookery_core::domain::provider::HarnessKind;
        let serial = matches!(entry.harness, HarnessKind::QwenCode | HarnessKind::Opencode);
        let prompt = format!("Task: {}\n\n{}", task.title, task.description);
        if serial {
            if let Err(error) = session
                .control
                .submit_turn(TurnInput {
                    text: prompt.clone(),
                    correlation_id: None,
                })
                .await
            {
                self.auth.revoke_worker(worker_id).await;
                if let Some(h) = broker_task {
                    h.abort();
                }
                let mut failed = worker.clone();
                failed.state = WorkerState::Failed;
                failed.updated_at = self.clock.now();
                self.store
                    .update_worker(&failed, WorkerState::Starting)
                    .await?;
                return Err(ServerError::from(error));
            }
        }

        // The adapter must have launched through the workspace-bound launcher.
        // Persist the runtime-issued identity before marking worker/task active.
        let Some((runtime_process_id, process_identity)) = captured_process
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            let _ = session
                .control
                .shutdown(ShutdownMode::Graceful {
                    timeout: Duration::from_secs(2),
                })
                .await;
            self.auth.revoke_worker(worker_id).await;
            if let Some(h) = broker_task {
                h.abort();
            }
            let mut failed = worker.clone();
            failed.state = WorkerState::Failed;
            failed.updated_at = self.clock.now();
            let _ = self
                .store
                .update_worker(&failed, WorkerState::Starting)
                .await;
            return Err(ServerError::internal(
                "adapter started without a supervised worker process",
            ));
        };
        let proc_record_id = ProcessId::new();
        let launch_key = format!("{worker_id}:{}", task.attempts);
        if let Err(error) = self
            .store
            .insert_process(&ProcessRecord {
                id: proc_record_id,
                worker_id,
                workspace_id: workspace.id,
                identity: process_identity,
                state: ProcessRecordState::Running,
                launch_key,
                started_at: now,
            })
            .await
        {
            let _ = session
                .control
                .shutdown(ShutdownMode::Graceful {
                    timeout: Duration::from_secs(2),
                })
                .await;
            let _ = self
                .runtime
                .terminate_tree(runtime_process_id, Duration::from_secs(1))
                .await;
            self.auth.revoke_worker(worker_id).await;
            if let Some(h) = broker_task {
                h.abort();
            }
            let mut failed = worker.clone();
            failed.state = WorkerState::Failed;
            failed.updated_at = self.clock.now();
            let _ = self
                .store
                .update_worker(&failed, WorkerState::Starting)
                .await;
            return Err(ServerError::from(error));
        }

        let mut running_worker = worker;
        running_worker.state = WorkerState::Busy;
        running_worker.process = Some(proc_record_id);
        running_worker.session_id = session.control.session_id();
        running_worker.updated_at = self.clock.now();
        self.store
            .update_worker(&running_worker, WorkerState::Starting)
            .await?;

        task.assigned_worker = Some(worker_id);
        task.state = TaskState::Running;
        task.updated_at = self.clock.now();
        self.store.update_task(&task, TaskState::Assigned).await?;

        let _ = self
            .events
            .emit(
                Some(run.id),
                Actor::Daemon,
                EventKind::WorkerSpawned {
                    worker_id,
                    profile: entry.profile.clone(),
                    route: Some(entry.id.clone()),
                },
            )
            .await;
        let _ = self
            .events
            .emit(
                Some(run.id),
                Actor::Daemon,
                EventKind::TaskStateChanged {
                    task_id: task.id,
                    from: TaskState::Assigned,
                    to: TaskState::Running,
                    reason: Some(format!("assigned to worker {worker_id}")),
                },
            )
            .await;

        let control = Arc::clone(&session.control);

        self.live_workers.lock().await.insert(
            worker_id,
            LiveWorker {
                run_id: run.id,
                control: Arc::clone(&control),
                workspace,
                process_record_id: proc_record_id,
                reservations,
                broker_task,
                #[cfg(unix)]
                _broker_listener: broker_listener,
            },
        );

        // Spawn event supervisor before submitting the turn so no events are missed.
        let sched = Arc::clone(self);
        let run_id = run.id;
        let task_id = task.id;
        let billing_mode = entry.billing_mode;
        let route_id = entry.id.clone();
        let profile_name = entry.profile.clone();
        let max_restarts = policy.limits.max_restarts_per_worker;
        tokio::spawn(async move {
            sched
                .supervise_worker_events(
                    run_id,
                    worker_id,
                    task_id,
                    profile_name,
                    route_id,
                    billing_mode,
                    max_restarts,
                    session.events,
                )
                .await;
        });

        if serial {
            return Ok(worker_id);
        }
        // Submit the initial turn to the worker session.
        if let Err(err) = control
            .submit_turn(TurnInput {
                text: prompt,
                correlation_id: None,
            })
            .await
        {
            let _ = self
                .handle_worker_failure(
                    run.id,
                    worker_id,
                    task.id,
                    &entry.profile,
                    err.class,
                    &err.message,
                    max_restarts,
                )
                .await;
        }

        Ok(worker_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn supervise_worker_events(
        self: Arc<Self>,
        run_id: RunId,
        worker_id: WorkerId,
        task_id: TaskId,
        profile: rookery_core::ids::ProfileName,
        route: RouteId,
        billing_mode: BillingMode,
        max_restarts: u32,
        mut events: AdapterEventStream,
    ) {
        let mut saw_error = false;
        let mut turn_completed_ok = false;

        while let Some(ev) = events.next().await {
            match ev {
                AdapterEvent::SessionStarted {
                    session_id,
                    model,
                    account_label,
                } => {
                    if let Ok(mut w) = self.store.get_worker(worker_id).await {
                        let expected = w.state;
                        if session_id.is_some() {
                            w.session_id = session_id;
                        }
                        w.observed_identity = Some(ObservedIdentity {
                            account_label,
                            model,
                            billing_mode: Some(billing_mode),
                            observed_at: self.clock.now(),
                        });
                        w.last_activity = Some(self.clock.now());
                        w.updated_at = self.clock.now();
                        let _ = self.store.update_worker(&w, expected).await;
                    }
                }
                AdapterEvent::OutputDelta { text } => {
                    let _ = self
                        .events
                        .emit(
                            Some(run_id),
                            Actor::Worker(worker_id),
                            EventKind::WorkerOutput {
                                worker_id,
                                stream: OutputStream::Assistant,
                                text: redact(&text).into_owned(),
                            },
                        )
                        .await;
                }
                AdapterEvent::ToolCall { name, summary, .. } => {
                    let _ = self
                        .events
                        .emit(
                            Some(run_id),
                            Actor::Worker(worker_id),
                            EventKind::Diagnostic {
                                level: "info".into(),
                                message: redact(&format!(
                                    "worker {worker_id} tool call {name}: {summary}"
                                ))
                                .into_owned(),
                            },
                        )
                        .await;
                }
                AdapterEvent::ApprovalRequested {
                    request_id,
                    action,
                    detail,
                } => {
                    let now = self.clock.now();
                    let summary = redact(&format!("{action}: {detail}")).into_owned();
                    let approval = Approval {
                        id: ApprovalId::new(),
                        run_id: Some(run_id),
                        subject: ApprovalSubject::ProviderRequest {
                            worker_id,
                            request_id,
                            action: redact(&action).into_owned(),
                        },
                        state: ApprovalState::Pending,
                        requested_at: now,
                        resolved_by: None,
                        resolved_at: None,
                        reason: None,
                    };
                    if self.store.insert_approval(&approval).await.is_ok() {
                        self.pending_provider_approvals
                            .lock()
                            .await
                            .insert((worker_id, request_id), task_id);
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Worker(worker_id),
                                EventKind::ApprovalRequested {
                                    approval_id: approval.id,
                                    summary,
                                },
                            )
                            .await;
                        if let Ok(t) = self.store.get_task(task_id).await {
                            if t.state == TaskState::Running {
                                let _ = self
                                    .store
                                    .transition_task(
                                        task_id,
                                        TaskState::Running,
                                        TaskState::Waiting(WaitReason::Approval),
                                        now,
                                    )
                                    .await;
                                let _ = self
                                    .events
                                    .emit(
                                        Some(run_id),
                                        Actor::Daemon,
                                        EventKind::TaskStateChanged {
                                            task_id,
                                            from: TaskState::Running,
                                            to: TaskState::Waiting(WaitReason::Approval),
                                            reason: Some("awaiting operator approval".into()),
                                        },
                                    )
                                    .await;
                            }
                        }
                    }
                }
                AdapterEvent::MessageHandedOff { message_id } => {
                    let _ = self
                        .store
                        .transition_message(
                            message_id,
                            MessageState::Pending,
                            MessageState::Delivered,
                            self.clock.now(),
                        )
                        .await;
                }
                AdapterEvent::TurnCompleted { outcome, usage } => {
                    let now = self.clock.now();
                    if let Some(u) = usage {
                        let spend = u.cost.map(|m| (m, Provenance::Reported));
                        let _ = self
                            .store
                            .record_usage(&UsageRecord {
                                run_id,
                                task_id: Some(task_id),
                                worker_id: Some(worker_id),
                                route: Some(route.clone()),
                                billing_mode,
                                input_tokens: u.input_tokens,
                                output_tokens: u.output_tokens,
                                spend,
                                wall_ms: None,
                                local_compute_ms: None,
                                plan_review: false,
                                recorded_at: now,
                            })
                            .await;
                    }

                    match outcome {
                        TurnOutcome::Completed => {
                            turn_completed_ok = true;
                            // Deliver any queued inbox messages before releasing the worker!
                            let delivered_more = self.deliver_pending_messages(worker_id).await;
                            if delivered_more {
                                continue;
                            }
                            self.finish_worker_turn_success(run_id, worker_id, task_id)
                                .await;
                        }
                        TurnOutcome::Interrupted => {
                            if let Ok(mut w) = self.store.get_worker(worker_id).await {
                                let expected = w.state;
                                if expected.can_transition_to(&WorkerState::Paused) {
                                    w.state = WorkerState::Paused;
                                    w.updated_at = now;
                                    let _ = self.store.update_worker(&w, expected).await;
                                }
                            }
                        }
                        TurnOutcome::Failed => {
                            if !saw_error {
                                saw_error = true;
                                let _ = self
                                    .handle_worker_failure(
                                        run_id,
                                        worker_id,
                                        task_id,
                                        &profile,
                                        FailureClass::Crashed,
                                        "turn failed",
                                        max_restarts,
                                    )
                                    .await;
                            }
                        }
                    }
                }
                AdapterEvent::Error { class, message } => {
                    saw_error = true;
                    let _ = self
                        .handle_worker_failure(
                            run_id,
                            worker_id,
                            task_id,
                            &profile,
                            class,
                            &message,
                            max_restarts,
                        )
                        .await;
                }
                AdapterEvent::Exited { code } => {
                    if let Some(live) = self.live_workers.lock().await.remove(&worker_id) {
                        let _ = self.store.mark_process_exited(live.process_record_id).await;
                        if let Some(h) = live.broker_task {
                            h.abort();
                        }
                        self.release_reservations(&live.reservations).await;
                        self.auth.revoke_worker(worker_id).await;
                    }
                    if !turn_completed_ok && !saw_error && code.is_some_and(|c| c != 0) {
                        let _ = self
                            .handle_worker_failure(
                                run_id,
                                worker_id,
                                task_id,
                                &profile,
                                FailureClass::Crashed,
                                &format!("worker exited with status {code:?}"),
                                max_restarts,
                            )
                            .await;
                    }
                    self.notify_all_active_runs().await;
                    break;
                }
                _ => {}
            }
        }
    }

    async fn finish_worker_turn_success(
        self: &Arc<Self>,
        run_id: RunId,
        worker_id: WorkerId,
        task_id: TaskId,
    ) {
        let now = self.clock.now();
        // Settle reservations: Spend/Quota -> Consumed, WorkerSlot/InferenceSlot -> Released.
        let res_ids = self
            .live_workers
            .lock()
            .await
            .get_mut(&worker_id)
            .map(|l| std::mem::take(&mut l.reservations))
            .unwrap_or_default();
        self.settle_completed_reservations(&res_ids).await;

        if let Ok(mut w) = self.store.get_worker(worker_id).await {
            let expected = w.state;
            if expected.can_transition_to(&WorkerState::Idle) {
                w.state = WorkerState::Idle;
                w.last_activity = Some(now);
                w.updated_at = now;
                let _ = self.store.update_worker(&w, expected).await;
                let _ = self
                    .events
                    .emit(
                        Some(run_id),
                        Actor::Daemon,
                        EventKind::WorkerStateChanged {
                            worker_id,
                            from: expected,
                            to: WorkerState::Idle,
                        },
                    )
                    .await;
            }
        }

        // Complete task if still Running (if worker already called submit_result, it's PendingReview).
        if let Ok(t) = self.store.get_task(task_id).await {
            if t.state == TaskState::Running {
                let _ = self
                    .store
                    .transition_task(task_id, TaskState::Running, TaskState::Complete, now)
                    .await;
                let _ = self
                    .events
                    .emit(
                        Some(run_id),
                        Actor::Daemon,
                        EventKind::TaskStateChanged {
                            task_id,
                            from: TaskState::Running,
                            to: TaskState::Complete,
                            reason: Some("turn completed".into()),
                        },
                    )
                    .await;
            }
        }

        // Freeing a worker/local inference slot may unblock queued tasks in this or other runs!
        self.notify_all_active_runs().await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_worker_failure(
        self: &Arc<Self>,
        run_id: RunId,
        worker_id: WorkerId,
        task_id: TaskId,
        profile: &rookery_core::ids::ProfileName,
        class: FailureClass,
        message: &str,
        max_restarts: u32,
    ) -> Result<(), ServerError> {
        let now = self.clock.now();
        let clean_msg = redact(message).into_owned();
        let _ = self
            .events
            .emit(
                Some(run_id),
                Actor::Daemon,
                EventKind::Diagnostic {
                    level: "error".into(),
                    message: format!("worker {worker_id} failure ({class:?}): {clean_msg}"),
                },
            )
            .await;

        // Shut down live worker tree and release slot reservations.
        let maybe_live = self.live_workers.lock().await.remove(&worker_id);
        let mut checkpoint_ref = None;
        if let Some(live) = maybe_live {
            let _ = live
                .control
                .shutdown(ShutdownMode::Graceful {
                    timeout: Duration::from_millis(500),
                })
                .await;
            let _ = self.store.mark_process_exited(live.process_record_id).await;
            if let Some(h) = live.broker_task {
                h.abort();
            }
            if let Ok(cp) = self.runtime.checkpoint(&live.workspace).await {
                checkpoint_ref = cp
                    .patch_path
                    .map(|p| p.display().to_string())
                    .or_else(|| cp.commit.map(|c| c.to_string()));
            }
            self.release_reservations(&live.reservations).await;
            self.auth.revoke_worker(worker_id).await;
        }

        match class.permitted_action() {
            FailureAction::PauseAccount => {
                // Quota exhausted or auth required: pause account & task, NEVER rotate accounts!
                let account_key = self.account_key_for_profile(profile).await;
                self.paused_accounts.lock().await.insert(account_key);

                if let Ok(mut w) = self.store.get_worker(worker_id).await {
                    let prev = w.state;
                    if prev.can_transition_to(&WorkerState::Paused) {
                        w.state = WorkerState::Paused;
                        w.updated_at = now;
                        let _ = self.store.update_worker(&w, prev).await;
                    }
                }
                if let Ok(t) = self.store.get_task(task_id).await {
                    if !t.state.is_terminal() && t.state != TaskState::Waiting(WaitReason::Quota) {
                        let prev = t.state;
                        let _ = self
                            .store
                            .transition_task(
                                task_id,
                                prev,
                                TaskState::Waiting(WaitReason::Quota),
                                now,
                            )
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id,
                                    from: prev,
                                    to: TaskState::Waiting(WaitReason::Quota),
                                    reason: Some(format!(
                                        "{class:?}: paused without account or billing fallback ({clean_msg})"
                                    )),
                                },
                            )
                            .await;
                    }
                }
            }
            FailureAction::StopTask => {
                // Content refusal: stop task immediately; never retry or replay.
                self.mark_worker_terminal(worker_id, WorkerState::Failed, now)
                    .await;
                if let Ok(t) = self.store.get_task(task_id).await {
                    if !t.state.is_terminal() {
                        let prev = t.state;
                        let _ = self
                            .store
                            .transition_task(task_id, prev, TaskState::Failed, now)
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id,
                                    from: prev,
                                    to: TaskState::Failed,
                                    reason: Some(format!(
                                        "content refusal stopped task without retry: {clean_msg}"
                                    )),
                                },
                            )
                            .await;
                    }
                }
                self.notify_all_active_runs().await;
            }
            FailureAction::PauseForClarification => {
                self.mark_worker_terminal(worker_id, WorkerState::Failed, now)
                    .await;
                if let Ok(t) = self.store.get_task(task_id).await {
                    if !t.state.is_terminal() {
                        let prev = t.state;
                        let _ = self
                            .store
                            .transition_task(
                                task_id,
                                prev,
                                TaskState::Waiting(WaitReason::Clarification),
                                now,
                            )
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id,
                                    from: prev,
                                    to: TaskState::Waiting(WaitReason::Clarification),
                                    reason: Some(clean_msg),
                                },
                            )
                            .await;
                    }
                }
            }
            FailureAction::RetryThenFallback => {
                self.mark_worker_terminal(worker_id, WorkerState::Failed, now)
                    .await;
                if let Ok(t) = self.store.get_task(task_id).await {
                    if !t.state.is_terminal() {
                        let prev = t.state;
                        // Bounded restart: allow up to `max_restarts` replacements (1 initial + max_restarts retries).
                        if t.attempts <= max_restarts {
                            let _ = self
                                .store
                                .transition_task(task_id, prev, TaskState::Queued, now)
                                .await;
                            let _ = self
                                .events
                                .emit(
                                    Some(run_id),
                                    Actor::Daemon,
                                    EventKind::TaskStateChanged {
                                        task_id,
                                        from: prev,
                                        to: TaskState::Queued,
                                        reason: Some(format!(
                                            "bounded restart after {class:?} (checkpoint: {})",
                                            checkpoint_ref.as_deref().unwrap_or("clean")
                                        )),
                                    },
                                )
                                .await;
                        } else {
                            let _ = self
                                .store
                                .transition_task(task_id, prev, TaskState::Failed, now)
                                .await;
                            let _ = self
                                .events
                                .emit(
                                    Some(run_id),
                                    Actor::Daemon,
                                    EventKind::TaskStateChanged {
                                        task_id,
                                        from: prev,
                                        to: TaskState::Failed,
                                        reason: Some(format!(
                                            "bounded restarts ({max_restarts}) exhausted: {clean_msg}"
                                        )),
                                    },
                                )
                                .await;
                        }
                    }
                }
                self.notify_all_active_runs().await;
            }
            _ => {
                self.mark_worker_terminal(worker_id, WorkerState::Failed, now)
                    .await;
                if let Ok(t) = self.store.get_task(task_id).await {
                    if !t.state.is_terminal() {
                        let prev = t.state;
                        let _ = self
                            .store
                            .transition_task(task_id, prev, TaskState::Failed, now)
                            .await;
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::TaskStateChanged {
                                    task_id,
                                    from: prev,
                                    to: TaskState::Failed,
                                    reason: Some(clean_msg),
                                },
                            )
                            .await;
                    }
                }
                self.notify_all_active_runs().await;
            }
        }
        Ok(())
    }

    /// Forward an operator's approval decision to a waiting provider session
    /// (e.g. Codex command/file approval).
    pub async fn resolve_provider_approval(
        &self,
        worker_id: WorkerId,
        request_id: ProviderRequestId,
        decision: ApprovalDecision,
        reason: Option<String>,
    ) {
        let control = self
            .live_workers
            .lock()
            .await
            .get(&worker_id)
            .map(|l| Arc::clone(&l.control));
        let task_id = self
            .pending_provider_approvals
            .lock()
            .await
            .remove(&(worker_id, request_id));

        if let Some(ctrl) = control {
            let response = match decision {
                ApprovalDecision::Grant => ApprovalResponse::Allow,
                ApprovalDecision::Deny => ApprovalResponse::Deny {
                    reason: reason.unwrap_or_else(|| "denied by operator".into()),
                },
            };
            let _ = ctrl.respond_approval(request_id, response).await;
        }
        if let Some(tid) = task_id {
            if let Ok(t) = self.store.get_task(tid).await {
                if t.state == TaskState::Waiting(WaitReason::Approval) {
                    let _ = self
                        .store
                        .transition_task(
                            tid,
                            TaskState::Waiting(WaitReason::Approval),
                            TaskState::Running,
                            self.clock.now(),
                        )
                        .await;
                }
            }
        }
    }

    /// Wake an idle worker when a durable message arrives in its inbox.
    pub async fn wake_worker(&self, worker_id: WorkerId) {
        let _ = self.deliver_pending_messages(worker_id).await;
    }

    /// Attempt to deliver pending durable messages to `worker_id`. Returns true
    /// if at least one message was handed off to the worker.
    pub async fn deliver_pending_messages(&self, worker_id: WorkerId) -> bool {
        let (control, run_id) = {
            let guard = self.live_workers.lock().await;
            let Some(live) = guard.get(&worker_id) else {
                return false;
            };
            (Arc::clone(&live.control), live.run_id)
        };

        let Ok(messages) = self.store.inbox(worker_id, 0, 20).await else {
            return false;
        };
        let pending: Vec<_> = messages
            .into_iter()
            .filter(|m| m.state == MessageState::Pending)
            .collect();
        if pending.is_empty() {
            return false;
        }

        let mut handed_off = false;
        for msg in pending {
            let delivery = MessageDelivery {
                message_id: msg.id,
                sender_label: format!("{:?}", msg.sender),
                body: msg.body.clone(),
                correlation_id: msg.correlation_id,
            };
            match control.deliver_message(&delivery).await {
                Ok(DeliveryOutcome::HandedOff { .. }) => {
                    handed_off = true;
                    let now = self.clock.now();
                    if self
                        .store
                        .transition_message(
                            msg.id,
                            MessageState::Pending,
                            MessageState::Delivered,
                            now,
                        )
                        .await
                        .is_ok()
                    {
                        let _ = self
                            .events
                            .emit(
                                Some(run_id),
                                Actor::Daemon,
                                EventKind::MessageStateChanged {
                                    message_id: msg.id,
                                    to: MessageState::Delivered,
                                },
                            )
                            .await;
                    }
                    if let Ok(mut w) = self.store.get_worker(worker_id).await {
                        if w.state == WorkerState::Idle {
                            w.state = WorkerState::Busy;
                            w.updated_at = now;
                            let _ = self.store.update_worker(&w, WorkerState::Idle).await;
                        }
                    }
                }
                Ok(DeliveryOutcome::Queued { .. }) => {
                    // Busy without mid-turn steering; stays Pending until turn finishes.
                    break;
                }
                Err(_) => break,
            }
        }
        handed_off
    }

    // ---- Run & daemon lifecycle controls -----------------------------------

    pub async fn pause_run(&self, run_id: RunId) -> Result<Run, ServerError> {
        self.pause_run_internal(run_id, "paused by operator").await
    }

    async fn pause_run_internal(&self, run_id: RunId, reason: &str) -> Result<Run, ServerError> {
        let now = self.clock.now();
        let run = self.store.get_run(run_id).await?;
        if run.state == RunState::Paused {
            return Ok(run);
        }
        let prev = run.state;
        let updated = self
            .store
            .transition_run(run_id, prev, RunState::Paused, now)
            .await?;

        // Cancel active turns and mark live workers paused.
        let worker_controls: Vec<(WorkerId, Arc<dyn SessionControl>)> = self
            .live_workers
            .lock()
            .await
            .iter()
            .filter(|(_, l)| l.run_id == run_id)
            .map(|(&wid, l)| (wid, Arc::clone(&l.control)))
            .collect();
        for (wid, ctrl) in worker_controls {
            let _ = ctrl.cancel_turn().await;
            if let Ok(mut w) = self.store.get_worker(wid).await {
                let wprev = w.state;
                if wprev.can_transition_to(&WorkerState::Paused) {
                    w.state = WorkerState::Paused;
                    w.updated_at = now;
                    let _ = self.store.update_worker(&w, wprev).await;
                }
            }
        }

        self.events
            .emit(
                Some(run_id),
                Actor::Operator,
                EventKind::RunStateChanged {
                    from: prev,
                    to: RunState::Paused,
                    reason: Some(reason.to_owned()),
                },
            )
            .await?;
        Ok(updated)
    }

    pub async fn resume_run(self: &Arc<Self>, run_id: RunId) -> Result<Run, ServerError> {
        let now = self.clock.now();
        let run = self.store.get_run(run_id).await?;
        let prev = run.state;
        if !matches!(prev, RunState::Paused | RunState::Interrupted) {
            return Err(ServerError::conflict(format!(
                "run `{run_id}` is in state `{prev:?}` and cannot be resumed"
            )));
        }

        // Clear any paused account flags and move quota-waiting tasks back to Queued if operator resumed.
        self.paused_accounts.lock().await.clear();
        let tasks = self.store.list_tasks(run_id).await?;
        for t in tasks {
            if matches!(
                t.state,
                TaskState::Waiting(WaitReason::Quota | WaitReason::LocalCompute)
            ) {
                let _ = self
                    .store
                    .transition_task(t.id, t.state, TaskState::Queued, now)
                    .await;
            }
        }

        let updated = self
            .store
            .transition_run(run_id, prev, RunState::Running, now)
            .await?;
        self.events
            .emit(
                Some(run_id),
                Actor::Operator,
                EventKind::RunStateChanged {
                    from: prev,
                    to: RunState::Running,
                    reason: Some("resumed by operator".into()),
                },
            )
            .await?;

        self.notify_run(run_id);
        Ok(updated)
    }

    pub async fn stop_run(
        &self,
        run_id: RunId,
        mode: StopMode,
    ) -> Result<(Run, String), ServerError> {
        let now = self.clock.now();
        let run = self.store.get_run(run_id).await?;
        if run.state.is_terminal() {
            return Ok((run, "run is already in a terminal state".into()));
        }
        let prev = run.state;
        if prev != RunState::Stopping && prev.can_transition_to(&RunState::Stopping) {
            let _ = self
                .store
                .transition_run(run_id, prev, RunState::Stopping, now)
                .await?;
        }

        // Terminate all live workers of this run and checkpoint workspaces (preserving patches!).
        let run_workers: Vec<(WorkerId, LiveWorker)> = {
            let mut map = self.live_workers.lock().await;
            let ids: Vec<WorkerId> = map
                .iter()
                .filter(|(_, l)| l.run_id == run_id)
                .map(|(&id, _)| id)
                .collect();
            ids.into_iter()
                .filter_map(|id| map.remove(&id).map(|l| (id, l)))
                .collect()
        };

        let mut checkpointed = 0u32;
        let mut terminated = 0u32;
        for (wid, live) in run_workers {
            let _ = live
                .control
                .shutdown(ShutdownMode::Graceful {
                    timeout: Duration::from_secs(2),
                })
                .await;
            terminated += 1;
            let _ = self.store.mark_process_exited(live.process_record_id).await;
            if let Some(h) = live.broker_task {
                h.abort();
            }
            if self.runtime.checkpoint(&live.workspace).await.is_ok() {
                checkpointed += 1;
            }
            self.release_reservations(&live.reservations).await;
            self.mark_worker_terminal(wid, WorkerState::Exited, now)
                .await;
        }
        self.auth.revoke_run(run_id).await;

        // Release any remaining held reservations for this run.
        if let Ok(held) = self
            .store
            .list_reservations(run_id, Some(ReservationState::Held))
            .await
        {
            let ids: Vec<ReservationId> = held.into_iter().map(|r| r.id).collect();
            self.release_reservations(&ids).await;
        }

        let target_state = match mode {
            StopMode::Checkpoint => RunState::Interrupted,
            StopMode::StopWorkers => {
                // Cancel non-terminal tasks.
                if let Ok(tasks) = self.store.list_tasks(run_id).await {
                    for t in tasks {
                        if !t.state.is_terminal() {
                            let _ = self
                                .store
                                .transition_task(t.id, t.state, TaskState::Canceled, now)
                                .await;
                        }
                    }
                }
                RunState::Canceled
            }
        };

        let current_state = self.store.get_run(run_id).await?.state;
        let final_run = if current_state != target_state {
            self.store
                .transition_run(run_id, current_state, target_state, now)
                .await?
        } else {
            self.store.get_run(run_id).await?
        };

        let msg = match mode {
            StopMode::Checkpoint => format!(
                "run checkpointed and marked interrupted ({checkpointed} checkpoint(s), {terminated} worker(s) stopped); resume later with `rookery resume`"
            ),
            StopMode::StopWorkers => format!(
                "run canceled ({terminated} worker(s) terminated, {checkpointed} checkpoint(s)/patches preserved)"
            ),
        };
        let _ = self
            .events
            .emit(
                Some(run_id),
                Actor::Operator,
                EventKind::RunStateChanged {
                    from: prev,
                    to: target_state,
                    reason: Some(msg.clone()),
                },
            )
            .await;

        Ok((final_run, msg))
    }

    pub async fn cleanup_run(&self, run_id: RunId) -> Result<CleanupResponse, ServerError> {
        let run = self.store.get_run(run_id).await?;
        if !run.state.is_terminal() {
            return Err(ServerError::conflict(format!(
                "cannot clean up active run `{run_id}` in state `{:?}`; stop it first",
                run.state
            )));
        }

        let workspaces = self
            .run_workspaces
            .lock()
            .await
            .get(&run_id)
            .cloned()
            .unwrap_or_default();

        let mode = if run.state == RunState::Canceled {
            CleanupMode::PreserveThenRemove
        } else {
            CleanupMode::RefuseIfUnpreserved
        };

        let mut removed = 0u32;
        let mut refused = 0u32;
        let mut preserved_patches = Vec::new();
        let mut remaining = Vec::new();

        for ws in workspaces {
            match self.runtime.cleanup(&ws, mode).await {
                Ok(report) => {
                    if let Some(patch) = report.preserved_patch {
                        preserved_patches.push(patch.display().to_string());
                    }
                    if report.removed {
                        removed += 1;
                    } else {
                        refused += 1;
                        remaining.push(ws);
                    }
                }
                Err(_) => {
                    // Never force-remove dirty or unreviewed checkouts!
                    refused += 1;
                    remaining.push(ws);
                }
            }
        }

        if remaining.is_empty() {
            self.run_workspaces.lock().await.remove(&run_id);
        } else {
            self.run_workspaces.lock().await.insert(run_id, remaining);
        }

        Ok(CleanupResponse {
            removed,
            refused,
            preserved_patches,
        })
    }

    pub async fn stop_daemon(&self, mode: StopMode) -> Result<StopReport, ServerError> {
        let runs = self.store.list_runs(&RunFilter::default()).await?;
        let mut checkpointed = 0u32;
        let mut terminated = 0u32;

        for run in runs {
            if run.state.is_terminal() {
                continue;
            }
            let live_before = self
                .live_workers
                .lock()
                .await
                .values()
                .filter(|l| l.run_id == run.id)
                .count() as u32;
            let _ = self.stop_run(run.id, mode).await;
            terminated = terminated.saturating_add(live_before);
            checkpointed = checkpointed.saturating_add(live_before);
        }

        let message = match mode {
            StopMode::Checkpoint => format!(
                "daemon stopping gracefully: checkpointed {checkpointed} worker(s) and marked active runs interrupted (resumable)"
            ),
            StopMode::StopWorkers => format!(
                "daemon stopping: terminated {terminated} worker(s) with patches preserved and canceled active runs"
            ),
        };
        Ok(StopReport {
            checkpointed,
            terminated,
            message,
        })
    }

    /// Invoked whenever a security scope is revised or revoked: immediately
    /// stops workers and pauses affected cybersecurity runs.
    pub async fn on_scope_changed(&self, scope_id: ScopeId) -> Result<(), ServerError> {
        let runs = self.store.list_runs(&RunFilter::default()).await?;
        for run in runs {
            if run.state.is_terminal() || run.mode != RunMode::Cybersecurity {
                continue;
            }
            if run.scope.as_ref().is_some_and(|s| s.scope_id == scope_id) {
                let _ = self.stop_run(run.id, StopMode::Checkpoint).await;
                if let Some(plan_id) = run.plan_id {
                    let now = self.clock.now();
                    let stale_digest =
                        rookery_core::digest::ContentDigest::of_bytes(b"scope-changed");
                    let _ = self
                        .store
                        .invalidate_plan_approvals(plan_id, &stale_digest, now)
                        .await;
                }
            }
        }
        Ok(())
    }

    /// Reconcile persisted running processes, active runs, and unacked messages
    /// after a daemon crash/restart. Never kills based on stale PID alone.
    pub async fn reconcile_on_startup(&self) -> Result<ReconcileReport, ServerError> {
        let now = self.clock.now();
        let mut report = ReconcileReport::default();

        let running_procs = self.store.list_running_processes().await?;
        for rec in running_procs {
            report.processes_checked += 1;
            let liveness = self
                .runtime
                .reconcile(&rec.identity)
                .await
                .unwrap_or(ProcessLiveness::Gone);
            match liveness {
                ProcessLiveness::Alive => {
                    // Leave running; operator/scheduler will reconcile explicitly.
                }
                ProcessLiveness::Gone => {
                    let _ = self.store.mark_process_exited(rec.id).await;
                    report.processes_marked_exited += 1;
                    self.mark_worker_lost_then_terminal(rec.worker_id, WorkerState::Exited, now)
                        .await;
                    self.recover_worker_task(rec.worker_id, now).await;
                }
                ProcessLiveness::Mismatch => {
                    // Never kill a mismatched/reused PID!
                    let _ = self.store.mark_process_exited(rec.id).await;
                    report.processes_marked_exited += 1;
                    report.process_mismatches += 1;
                    self.mark_worker_lost_then_terminal(rec.worker_id, WorkerState::Failed, now)
                        .await;
                    self.recover_worker_task(rec.worker_id, now).await;
                }
            }
        }

        // Transition non-terminal active runs to Interrupted and requeue unacked Delivered messages.
        let runs = self.store.list_runs(&RunFilter::default()).await?;
        for run in runs {
            if matches!(
                run.state,
                RunState::Planning | RunState::Running | RunState::Stopping
            ) && self
                .store
                .transition_run(run.id, run.state, RunState::Interrupted, now)
                .await
                .is_ok()
            {
                report.runs_interrupted += 1;
                let _ = self
                    .events
                    .emit(
                        Some(run.id),
                        Actor::Daemon,
                        EventKind::RunStateChanged {
                            from: run.state,
                            to: RunState::Interrupted,
                            reason: Some("daemon restarted; run reconciled as interrupted".into()),
                        },
                    )
                    .await;
            }
            if !run.state.is_terminal() {
                // Requeue any Delivered messages so they are redelivered with a higher sequence.
                let cutoff = now.add(Duration::from_secs(1));
                if let Ok(requeued) = self.store.requeue_unacked(run.id, cutoff).await {
                    report.messages_requeued = report.messages_requeued.saturating_add(requeued);
                }
                // Release stale Held reservations from the previous daemon process.
                if let Ok(held) = self
                    .store
                    .list_reservations(run.id, Some(ReservationState::Held))
                    .await
                {
                    let ids: Vec<ReservationId> = held.into_iter().map(|r| r.id).collect();
                    self.release_reservations(&ids).await;
                }
            }
        }

        Ok(report)
    }

    /// Recover a nonterminal task whose process disappeared while the daemon
    /// was down. A task may be retried only within the run's configured bound.
    async fn recover_worker_task(&self, worker_id: WorkerId, now: Timestamp) {
        let Ok(worker) = self.store.get_worker(worker_id).await else {
            return;
        };
        let Some(task_id) = worker.task_id else {
            return;
        };
        let Ok(mut task) = self.store.get_task(task_id).await else {
            return;
        };
        if task.state.is_terminal() {
            return;
        }
        let max_restarts = match self.store.get_run(task.run_id).await {
            Ok(run) => self
                .effective_policy_for_run(&run)
                .await
                .map(|policy| policy.limits.max_restarts_per_worker)
                .unwrap_or(0),
            Err(_) => 0,
        };
        let from = task.state;
        if task.attempts <= max_restarts {
            task.state = TaskState::Queued;
            task.assigned_worker = None;
        } else {
            task.state = TaskState::Failed;
        }
        task.updated_at = now;
        if self.store.update_task(&task, from).await.is_ok() {
            let reason = if task.state == TaskState::Queued {
                "worker process was lost during daemon restart; task queued for a bounded replacement"
            } else {
                "worker process was lost during daemon restart; retry limit exhausted"
            };
            let _ = self
                .events
                .emit(
                    Some(task.run_id),
                    Actor::Daemon,
                    EventKind::TaskStateChanged {
                        task_id,
                        from,
                        to: task.state,
                        reason: Some(reason.into()),
                    },
                )
                .await;
        }
    }

    // ---- Helpers -----------------------------------------------------------

    async fn effective_policy_for_run(&self, run: &Run) -> Result<EffectivePolicy, ServerError> {
        if let Some(p) = self.run_policies.lock().await.get(&run.id).cloned() {
            return Ok(p);
        }
        let cfg = self.config.read().await;
        let p = cfg.authorize_team(&run.project, &run.team)?;
        self.run_policies.lock().await.insert(run.id, p.clone());
        Ok(p)
    }

    async fn check_plan_permits_writers(&self, run: &Run) -> Result<bool, ServerError> {
        let policy = self.effective_policy_for_run(run).await?;
        let Some(plan_id) = run.plan_id else {
            // A review-required run cannot become writable without a stored,
            // digest-bound plan and operator approval.
            return Ok(
                run.plan_review == rookery_core::domain::plan::PlanReviewMode::Off
                    && policy.plan_review.mode == rookery_core::domain::plan::PlanReviewMode::Off,
            );
        };
        let plan = self.store.get_plan(plan_id).await?;
        if plan.project != run.project
            || plan.team != run.team
            || !plan.state.permits_writers()
            || plan.current_revision.0 == 0
        {
            return Ok(false);
        }
        let rev = self
            .store
            .get_revision(plan_id, plan.current_revision)
            .await?;
        if !rev.verify_digest()
            || rev.plan_id != plan_id
            || rev.revision != plan.current_revision
            || rev.basis.policy_version != policy.version
            || rev.basis.scope != run.scope
            || rev.basis.base_commit != run.base_commit
            || rev.basis.review_mode != run.plan_review
        {
            return Ok(false);
        }
        if run.plan_review != policy.plan_review.mode {
            // The run may narrow review requirements, never waive a trusted
            // policy requirement or claim a different review basis.
            return Ok(false);
        }
        let open_blockers = self
            .store
            .list_questions(plan_id, true)
            .await?
            .into_iter()
            .any(|q| q.blocking);
        if open_blockers {
            return Ok(false);
        }
        let approvals = self
            .store
            .list_approvals(Some(ApprovalState::Granted), None)
            .await?;
        Ok(approvals.iter().any(|a| {
            a.authorizes(&rev.digest)
                && a.resolved_by == Some(Actor::Operator)
                && a.resolved_at.is_some_and(|at| at >= rev.created_at)
                && matches!(
                    a.subject,
                    ApprovalSubject::PlanRevision {
                        plan_id: pid,
                        revision,
                        ..
                    } if pid == plan_id && revision == rev.revision
                )
        }))
    }

    async fn build_routing_snapshot(&self, run_id: RunId) -> Result<Snapshot, ServerError> {
        let status = self.config.read().await.route_statuses.clone();

        // Gather ALL held reservations across EVERY non-terminal run so global
        // local inference pools are accurately enforced across runs.
        let mut held: Vec<Reservation> = Vec::new();
        let runs = self.store.list_runs(&RunFilter::default()).await?;
        for r in runs {
            if let Ok(res) = self
                .store
                .list_reservations(r.id, Some(ReservationState::Held))
                .await
            {
                held.extend(res);
            }
        }

        let usage = self.store.list_usage(run_id).await?;
        let spent: u64 = usage
            .iter()
            .filter_map(|u| u.spend.as_ref().map(|(m, _)| m.micros))
            .fold(0u64, u64::saturating_add);

        Ok(Snapshot {
            status,
            held,
            spent,
            overrun: false,
            weights: Default::default(),
        })
    }

    async fn account_key_for_profile(&self, profile: &rookery_core::ids::ProfileName) -> String {
        let cfg = self.config.read().await;
        cfg.machine
            .bindings
            .get(profile)
            .and_then(|b| {
                b.account_ref
                    .as_ref()
                    .map(|a| format!("{}:{}", b.provider, a))
            })
            .unwrap_or_else(|| profile.to_string())
    }

    async fn release_reservations(&self, ids: &[ReservationId]) {
        let now = self.clock.now();
        for &id in ids {
            let _ = self
                .store
                .settle_reservation(id, ReservationState::Released, now)
                .await;
        }
    }

    async fn settle_completed_reservations(&self, ids: &[ReservationId]) {
        let now = self.clock.now();
        for &id in ids {
            // Release slots; Spend/Quota could be Consumed, releasing is safe when usage is recorded.
            let _ = self
                .store
                .settle_reservation(id, ReservationState::Released, now)
                .await;
        }
    }

    async fn mark_worker_terminal(
        &self,
        worker_id: WorkerId,
        target: WorkerState,
        now: rookery_core::timestamp::Timestamp,
    ) {
        if let Ok(mut w) = self.store.get_worker(worker_id).await {
            if w.state.is_terminal() {
                return;
            }
            let prev = w.state;
            if prev.can_transition_to(&target) {
                w.state = target;
                w.updated_at = now;
                let _ = self.store.update_worker(&w, prev).await;
            } else if prev.can_transition_to(&WorkerState::Stopping) {
                w.state = WorkerState::Stopping;
                w.updated_at = now;
                if self.store.update_worker(&w, prev).await.is_ok() {
                    w.state = target;
                    let _ = self.store.update_worker(&w, WorkerState::Stopping).await;
                }
            }
        }
    }

    async fn mark_worker_lost_then_terminal(
        &self,
        worker_id: WorkerId,
        target: WorkerState,
        now: rookery_core::timestamp::Timestamp,
    ) {
        if let Ok(mut w) = self.store.get_worker(worker_id).await {
            if w.state.is_terminal() {
                return;
            }
            let prev = w.state;
            if prev != WorkerState::Lost && prev.can_transition_to(&WorkerState::Lost) {
                w.state = WorkerState::Lost;
                w.updated_at = now;
                if self.store.update_worker(&w, prev).await.is_ok() {
                    w.state = target;
                    let _ = self.store.update_worker(&w, WorkerState::Lost).await;
                }
            } else {
                self.mark_worker_terminal(worker_id, target, now).await;
            }
        }
    }

    #[cfg(unix)]
    fn daemon_state_snapshot(self: &Arc<Self>) -> crate::state::DaemonState {
        let (shutdown_tx, _) = tokio::sync::broadcast::channel(1);
        crate::state::DaemonState {
            store: Arc::clone(&self.store),
            runtime: Arc::clone(&self.runtime),
            clock: Arc::clone(&self.clock),
            auth: Arc::clone(&self.auth),
            events: Arc::clone(&self.events),
            config: Arc::clone(&self.config),
            adapters: Arc::clone(&self.adapters),
            plans: Arc::clone(&self.plans),
            scheduler: Arc::clone(self),
            state_dir: PathBuf::new(),
            started_at: self.clock.now(),
            bind_addr: Arc::new(RwLock::new("unix".into())),
            worker_bind_addr: Arc::clone(&self.worker_bind_addr),
            mcp_command: self.mcp_command.clone(),
            shutdown_tx,
        }
    }
}

fn planner_task(run: &Run, now: Timestamp, title: &str, description: String) -> Task {
    Task {
        id: TaskId::new(),
        run_id: run.id,
        plan_task: None,
        title: title.to_owned(),
        description,
        acceptance: Vec::new(),
        complexity: ComplexityBand::Simple,
        risk: RiskLevel::Low,
        family: Some("planning".into()),
        required_capabilities: BTreeSet::new(),
        depends_on: Vec::new(),
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 0,
        escalations: 0,
        created_at: now,
        updated_at: now,
        generation: 0,
    }
}

fn short_id(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .rev()
        .take(8)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

async fn resolve_git_head_sha(repo: &std::path::Path) -> Result<CommitSha, ServerError> {
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .arg("rev-parse")
        .arg("HEAD")
        .output()
        .await
        .map_err(|e| ServerError::dependency_unavailable(format!("git rev-parse failed: {e}")))?;
    if !out.status.success() {
        return Err(ServerError::invalid_config(format!(
            "repository `{}` has no valid HEAD commit",
            repo.display()
        )));
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    CommitSha::new(&sha).map_err(|e| ServerError::invalid_config(e.to_string()))
}
