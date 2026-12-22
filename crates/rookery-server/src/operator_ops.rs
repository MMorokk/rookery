//! Read models and helpers behind the resilience operator endpoints (Task
//! 12): route health, pools, run recovery, usage breakdowns, preflight
//! headroom and the synthetic recovery simulation. Everything here is
//! read-only except where a handler calls the recovery driver.
//!
//! Nothing here returns a credential: pools and bindings carry account
//! labels only, and every piece of provider-derived text is redacted.

use std::collections::{BTreeMap, BTreeSet};

use rookery_core::api::operator::{
    fraction_bp, AccountHeadroom, PoolList, PoolMemberView, PoolView, ProxyCompatState,
    ProxyCompatView, RecoveryActionOutcome, RecoveryActionResponse, RecoveryView, ResetLabel,
    RouteHealth, RoutesHealth, RunHealthSummary, RunRecovery, SimulateRecoveryRequest,
    SimulateRecoveryResponse, SimulatedFailover, SimulationFixture, UsageBreakdownRow,
    UsageGrouping,
};
use rookery_core::config::{EffectivePolicy, MachineConfig, RouteSelection};
use rookery_core::domain::budget::UsageRecord;
use rookery_core::domain::provider::HarnessKind;
use rookery_core::domain::run::RunState;
use rookery_core::domain::task::{Task, TaskState, WaitReason};
use rookery_core::domain::worker::RoleKind;
use rookery_core::domain::StateMachine;
use rookery_core::ids::{PoolName, ProfileName, RouteId, RunId, TaskId};
use rookery_core::redact::redact;
use rookery_core::resilience::{
    BucketScope, BucketState, Confidence, CooldownRecord, IncidentReport, QuotaBucket,
    RecoveryState, RecoveryWait, ResetSource,
};
use rookery_core::routing::{FailoverRequest, Requirements, Router as TaskRouter, Snapshot};
use rookery_core::traits::adapter::FailureClass;
use rookery_core::traits::store::{
    ApprovalStore, RunStore, RuntimeRecordStore, TaskStore, WorkerStore,
};

use crate::account_proxy::{compat_reason, ProxyCompat};
use crate::error::ServerError;
use crate::recovery::{is_parked, RecoveryOutcome};
use crate::state::DaemonState;

/// Proxy compatibility of a harness, as shown to operators.
pub(crate) fn proxy_view(state: &DaemonState, harness: HarnessKind) -> ProxyCompatView {
    let c = state.scheduler.proxy_compat(harness);
    ProxyCompatView {
        state: match c {
            ProxyCompat::Verified => ProxyCompatState::Verified,
            ProxyCompat::Unverified => ProxyCompatState::Unverified,
            ProxyCompat::Incompatible => ProxyCompatState::Incompatible,
        },
        reason: compat_reason(harness, c).to_owned(),
    }
}

fn pool_of(machine: &MachineConfig, profile: &ProfileName) -> Option<PoolName> {
    machine
        .account_pools
        .iter()
        .find(|(_, p)| p.members.contains(profile))
        .map(|(n, _)| n.clone())
}

fn model_of(rc: &rookery_core::config::RouteConfig) -> Option<String> {
    rc.model_id
        .clone()
        .or_else(|| rc.model_ref.as_ref().map(|m| m.to_string()))
}

/// The bucket record blocking `profile`'s account (and `model`), if any.
fn blocking_for(
    state: &DaemonState,
    machine: &MachineConfig,
    profile: &ProfileName,
    model: Option<&str>,
) -> Option<CooldownRecord> {
    let b = machine.bindings.get(profile)?;
    state
        .scheduler
        .health()
        .blocking(b.provider, b.account_ref.as_ref(), model)
}

fn used_bp(
    usage: &BTreeMap<ProfileName, rookery_core::resilience::AccountUsage>,
    profile: &ProfileName,
) -> Option<u32> {
    usage
        .get(profile)
        .and_then(|u| u.used_fraction)
        .and_then(fraction_bp)
}

/// `GET /v1/routes/health`.
pub(crate) async fn routes_health(state: &DaemonState) -> RoutesHealth {
    let machine = state.config.read().await.machine.clone();
    let usage = state.scheduler.health().usage();
    let mut routes = Vec::new();
    for (id, rc) in &machine.model_routes {
        let binding = machine.bindings.get(&rc.profile);
        let model = model_of(rc);
        let blocking = blocking_for(state, &machine, &rc.profile, model.as_deref());
        let used = used_bp(&usage, &rc.profile);
        let cap = binding.and_then(|b| b.usage_cap);
        let unknown = used.is_none();
        routes.push(RouteHealth {
            route: id.clone(),
            profile: rc.profile.clone(),
            provider: binding.map(|b| b.provider),
            harness: binding.map(|b| b.harness),
            account: binding.and_then(|b| b.account_ref.clone()),
            model,
            billing: rc.billing_mode,
            state: blocking.as_ref().map_or(BucketState::Healthy, |r| r.state),
            until: blocking.as_ref().and_then(|r| r.until),
            reset: blocking.as_ref().map_or(ResetLabel::Unknown, |r| {
                ResetLabel::for_bucket(r.state, r.until, r.reset_source)
            }),
            evidence: blocking
                .as_ref()
                .map(|r| redact(&r.last_incident.evidence).into_owned()),
            cap_bp: cap.and_then(|c| fraction_bp(c.max_fraction)),
            used_bp: used,
            unenforced: cap.is_some_and(|c| c.allow_unknown_usage) && unknown,
            cap_unenforceable: cap.is_some_and(|c| !c.allow_unknown_usage) && unknown,
            pool: pool_of(&machine, &rc.profile),
            proxy: binding.map(|b| proxy_view(state, b.harness)),
        });
    }
    RoutesHealth { routes }
}

/// `GET /v1/pools`: from machine config only, never a credential.
pub(crate) async fn pools(state: &DaemonState) -> PoolList {
    let machine = state.config.read().await.machine.clone();
    let usage = state.scheduler.health().usage();
    let mut pools = Vec::new();
    for (name, pool) in &machine.account_pools {
        let mut members = Vec::new();
        let mut harnesses = BTreeSet::new();
        for (i, profile) in pool.members.iter().enumerate() {
            let binding = machine.bindings.get(profile);
            if let Some(b) = binding {
                harnesses.insert(b.harness);
            }
            let blocking = blocking_for(state, &machine, profile, None);
            members.push(PoolMemberView {
                profile: profile.clone(),
                priority: u32::try_from(i).unwrap_or(u32::MAX),
                harness: binding.map(|b| b.harness),
                account: binding.and_then(|b| b.account_ref.clone()),
                cap_bp: binding
                    .and_then(|b| b.usage_cap)
                    .and_then(|c| fraction_bp(c.max_fraction)),
                switch_point_bp: binding.and_then(|b| fraction_bp(pool.switch_point(b))),
                used_bp: used_bp(&usage, profile),
                state: blocking.as_ref().map_or(BucketState::Healthy, |r| r.state),
                until: blocking.as_ref().and_then(|r| r.until),
                reset: blocking.as_ref().map_or(ResetLabel::Unknown, |r| {
                    ResetLabel::for_bucket(r.state, r.until, r.reset_source)
                }),
                proxy: binding.map(|b| proxy_view(state, b.harness)),
            });
        }
        let unverified: Vec<String> = harnesses
            .iter()
            .filter(|h| state.scheduler.proxy_compat(**h) != ProxyCompat::Verified)
            .map(|h| format!("{h:?}"))
            .collect();
        let (tier1_active, tier1_reason) = if !pool.in_session {
            (
                false,
                "in_session = false in machine config: route switching only (tier 2/3)".to_owned(),
            )
        } else if !unverified.is_empty() {
            (
                false,
                format!(
                    "in-session switching is off: harness {} not verified for the account proxy (live gate unverified); route switching (tier 2/3) applies",
                    unverified.join(", ")
                ),
            )
        } else {
            (
                true,
                "in-session switching through the account proxy (native runtime, cloud projects)"
                    .to_owned(),
            )
        };
        pools.push(PoolView {
            name: name.clone(),
            provider: pool.provider,
            switch_threshold_bp: fraction_bp(pool.switch_threshold).unwrap_or(10_000),
            in_session: pool.in_session,
            terms_acknowledged: pool.terms_acknowledged,
            tier1_active,
            tier1_reason,
            members,
        });
    }
    PoolList { pools }
}

fn wait_text(reason: RecoveryWait) -> &'static str {
    match reason {
        RecoveryWait::Capacity => "waiting for provider capacity",
        RecoveryWait::Permission => "waiting for the plan to permit writers",
        RecoveryWait::Budget => "waiting for budget",
        RecoveryWait::Identity => "waiting for identity or authentication",
        RecoveryWait::Review => {
            "no independent qualified reviewer: `recovery resume` once one is available"
        }
        RecoveryWait::OperatorPause => "waiting for the run to resume",
        RecoveryWait::UnknownEffect => "an effect of unknown outcome must be reconciled",
        RecoveryWait::Deadline => {
            "the run deadline passed: `recovery resume --extend-minutes N` to continue"
        }
    }
}

/// `GET /v1/runs/{run_id}/recovery`.
pub(crate) async fn run_recovery(
    state: &DaemonState,
    run_id: RunId,
) -> Result<RunRecovery, ServerError> {
    let run = state.store.get_run(run_id).await?;
    let tasks = state.store.list_tasks(run_id).await?;
    let mut recoveries = Vec::new();
    for t in &tasks {
        let Some(rec) = state.store.get_recovery(t.id).await? else {
            continue;
        };
        let (wake_at, blocked_reason) = match &rec.state {
            RecoveryState::Waiting { wake_at, reason } => {
                (*wake_at, Some(wait_text(*reason).to_owned()))
            }
            RecoveryState::NeedsReview { reason } => (
                None,
                Some(format!(
                    "needs operator review: {}",
                    redact(reason).into_owned()
                )),
            ),
            _ => (None, None),
        };
        let live = rec.generation == t.generation && !rec.state.is_terminal();
        let resumable = live
            && !t.state.is_terminal()
            && (is_parked(&rec.state)
                || matches!(
                    rec.state,
                    RecoveryState::Waiting {
                        reason: RecoveryWait::Capacity,
                        ..
                    }
                ));
        // A wake time the provider reported is labelled as such; one the
        // daemon computed (cooldown floor, recheck) is "estimated".
        let wake = match wake_at {
            None => ResetLabel::Unknown,
            Some(w) if rec.incident.retry_after == Some(w) => {
                ResetLabel::of(Some(w), rec.incident.reset_source)
            }
            Some(_) => ResetLabel::Estimated,
        };
        recoveries.push(RecoveryView {
            task_id: t.id,
            title: redact(&t.title).into_owned(),
            task_state: t.state,
            generation: rec.generation,
            state: rec.state.clone(),
            from_route: rec.from_route.clone(),
            to_route: rec.to_route.clone(),
            tier: rec.tier,
            incident: rec.incident.class,
            evidence: redact(&rec.incident.evidence).into_owned(),
            wake_at,
            wake,
            blocked_reason,
            resumable,
        });
    }
    let review_waits = state.scheduler.review_waits(run_id).await;
    let failovers = state
        .store
        .failover_counters(run_id)
        .await
        .map(|c| c.per_run)
        .unwrap_or(0);
    let pending_approvals = state
        .store
        .list_approvals(
            Some(rookery_core::domain::approval::ApprovalState::Pending),
            Some(run_id),
        )
        .await
        .map(|a| a.len())
        .unwrap_or(0);
    let deadline = state
        .scheduler
        .effective_policy_for_run(&run)
        .await
        .ok()
        .map(|p| crate::recovery::run_deadline(&run, &p));
    let summary = summarize(
        run.state,
        &tasks,
        &recoveries,
        !review_waits.is_empty() || pending_approvals > 0,
        failovers,
    );
    Ok(RunRecovery {
        run_id,
        summary,
        deadline,
        recoveries,
        review_waits,
        failovers,
        coordinator_generation: run.coordinator_generation,
    })
}

/// `healthy | degraded | blocked-on-dependencies | waiting-user | completed`.
pub(crate) fn summarize(
    run: RunState,
    tasks: &[Task],
    recoveries: &[RecoveryView],
    operator_needed: bool,
    failovers: u32,
) -> RunHealthSummary {
    if run.is_terminal() {
        return RunHealthSummary::Completed;
    }
    let open: Vec<&RecoveryView> = recoveries
        .iter()
        .filter(|r| !r.state.is_terminal() && !r.task_state.is_terminal())
        .collect();
    let user_wait = operator_needed
        || matches!(run, RunState::Paused | RunState::Interrupted)
        || open.iter().any(|r| is_parked(&r.state))
        || tasks.iter().any(|t| {
            matches!(
                t.state,
                TaskState::Waiting(WaitReason::Clarification | WaitReason::Approval)
            )
        });
    if user_wait {
        return RunHealthSummary::WaitingUser;
    }
    let active = tasks
        .iter()
        .any(|t| matches!(t.state, TaskState::Running | TaskState::Assigned));
    let waiting = tasks
        .iter()
        .any(|t| matches!(t.state, TaskState::Waiting(_)));
    if !active && waiting {
        return RunHealthSummary::BlockedOnDependencies;
    }
    if !open.is_empty() || failovers > 0 {
        return RunHealthSummary::Degraded;
    }
    RunHealthSummary::Healthy
}

/// The operator-facing form of a driver outcome.
pub(crate) fn action_response(outcome: RecoveryOutcome) -> RecoveryActionResponse {
    let (outcome, message) = match outcome {
        RecoveryOutcome::Resumed {
            route,
            tier,
            worker,
        } => (
            RecoveryActionOutcome::Resumed {
                route: route.clone(),
                tier,
                worker,
            },
            format!("resumed on {route} ({tier:?}) by worker {worker}"),
        ),
        RecoveryOutcome::Waiting { wake_at, reason } => (
            RecoveryActionOutcome::Waiting { wake_at, reason },
            format!(
                "waiting: {}{}",
                wait_text(reason),
                wake_at.map_or(String::new(), |t| format!(" (until {})", t.to_rfc3339()))
            ),
        ),
        RecoveryOutcome::NeedsReview { reason } => {
            let reason = redact(&reason).into_owned();
            (
                RecoveryActionOutcome::NeedsReview {
                    reason: reason.clone(),
                },
                format!("needs operator review: {reason}"),
            )
        }
        RecoveryOutcome::Abandoned => (
            RecoveryActionOutcome::Abandoned,
            "nothing to recover: the task or run finished".to_owned(),
        ),
        RecoveryOutcome::Superseded | RecoveryOutcome::Halted => (
            RecoveryActionOutcome::Superseded,
            "another handler owns this recovery; nothing was done".to_owned(),
        ),
    };
    RecoveryActionResponse { outcome, message }
}

/// Totals of `records` per group.
pub(crate) async fn usage_breakdown(
    state: &DaemonState,
    run_id: RunId,
    records: &[UsageRecord],
    by: UsageGrouping,
) -> Vec<UsageBreakdownRow> {
    let machine = state.config.read().await.machine.clone();
    let workers: BTreeMap<_, _> = state
        .store
        .list_workers(run_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|w| (w.id, w.role_kind))
        .collect();
    let mut rows: BTreeMap<String, UsageBreakdownRow> = BTreeMap::new();
    for r in records {
        let profile = r
            .route
            .as_ref()
            .and_then(|rt| machine.model_routes.get(rt))
            .map(|rc| rc.profile.clone());
        let key = match by {
            UsageGrouping::Task => r
                .task_id
                .map_or_else(|| "(no task)".to_owned(), |t| t.to_string()),
            UsageGrouping::Route => r
                .route
                .as_ref()
                .map_or_else(|| "(unknown route)".to_owned(), |rt| rt.to_string()),
            UsageGrouping::Phase => phase(r, &workers).to_owned(),
            UsageGrouping::Account => match &profile {
                Some(p) => {
                    let account = machine
                        .bindings
                        .get(p)
                        .and_then(|b| b.account_ref.as_ref())
                        .map_or_else(|| "(local)".to_owned(), |a| a.to_string());
                    format!("{account} ({p})")
                }
                None => "(unknown account)".to_owned(),
            },
        };
        let row = rows
            .entry(key.clone())
            .or_insert_with(|| UsageBreakdownRow {
                key,
                profile: (by == UsageGrouping::Account)
                    .then(|| profile.clone())
                    .flatten(),
                pool: (by == UsageGrouping::Account)
                    .then(|| profile.as_ref().and_then(|p| pool_of(&machine, p)))
                    .flatten(),
                records: 0,
                input_tokens: None,
                output_tokens: None,
                cost_usd_micros: None,
                account_quota_bp: None,
                incomplete: false,
            });
        row.records += 1;
        let add = |slot: &mut Option<u64>, v: Option<u64>| {
            if let Some(v) = v {
                *slot = Some(slot.unwrap_or(0).saturating_add(v));
            }
        };
        // Proxy rows carry only the account quota dimension; they do not
        // make the token totals incomplete.
        let proxy_row =
            r.account_quota_bp.is_some() && r.input_tokens.is_none() && r.output_tokens.is_none();
        if !proxy_row && (r.input_tokens.is_none() || r.output_tokens.is_none()) {
            row.incomplete = true;
        }
        add(&mut row.input_tokens, r.input_tokens);
        add(&mut row.output_tokens, r.output_tokens);
        add(
            &mut row.cost_usd_micros,
            r.spend.as_ref().map(|(m, _)| m.micros),
        );
        add(&mut row.account_quota_bp, r.account_quota_bp);
    }
    rows.into_values().collect()
}

fn phase(
    r: &UsageRecord,
    workers: &BTreeMap<rookery_core::ids::WorkerId, RoleKind>,
) -> &'static str {
    if r.plan_review {
        return "plan-review";
    }
    match r.worker_id.and_then(|w| workers.get(&w)) {
        Some(RoleKind::Coordinator) => "planning",
        Some(RoleKind::Reviewer) => "review",
        Some(_) => "execution",
        None => "unknown",
    }
}

/// Headroom of each role's account against its operator cap (spec 8.1:
/// a subscription account's remaining budget is measured against
/// `effective_cap()`).
pub(crate) fn headroom(
    state: &DaemonState,
    machine: &MachineConfig,
    policy: &EffectivePolicy,
) -> Vec<AccountHeadroom> {
    let usage = state.scheduler.health().usage();
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for (role, resolved) in &policy.roles {
        let profiles: Vec<ProfileName> = match &resolved.selection {
            RouteSelection::Fixed { profile, .. } => vec![profile.clone()],
            RouteSelection::Auto { candidates } => candidates
                .iter()
                .filter_map(|r| machine.model_routes.get(r).map(|rc| rc.profile.clone()))
                .collect(),
        };
        for profile in profiles {
            if !seen.insert((role.clone(), profile.clone())) {
                continue;
            }
            let Some(b) = machine.bindings.get(&profile) else {
                continue;
            };
            if !b.provider.is_cloud() {
                continue;
            }
            let cap_bp = fraction_bp(b.effective_cap()).unwrap_or(10_000);
            let used = used_bp(&usage, &profile);
            out.push(AccountHeadroom {
                role: role.to_string(),
                profile,
                cap_bp,
                used_bp: used,
                headroom_bp: used.map(|u| i64::from(cap_bp) - i64::from(u)),
            });
        }
    }
    out
}

/// `POST /v1/recovery/simulate` for the synthetic quota fixtures: each
/// candidate route of the task role is treated as exhausted in turn and
/// the failover selection is evaluated against the current config. Pure:
/// nothing is launched, reserved, persisted or recorded.
pub(crate) async fn simulate(
    state: &DaemonState,
    req: &SimulateRecoveryRequest,
) -> Result<SimulateRecoveryResponse, ServerError> {
    if req.fixture == SimulationFixture::QualityBaseline {
        return Err(ServerError::bad_request(
            "the quality-baseline fixture runs in the CLI (`rookery recovery simulate --fixture quality-baseline`), not in the daemon",
        ));
    }
    let cfg = state.config.read().await;
    let policy = cfg.authorize_team(&req.project, &req.team)?;
    let (role, _) = state
        .scheduler
        .default_role(&policy)
        .ok_or_else(|| ServerError::invalid_config("team defines no roles"))?;
    let candidates: Vec<RouteId> = match policy.roles.get(&role).map(|r| &r.selection) {
        Some(RouteSelection::Fixed { route, .. }) => vec![route.clone()],
        Some(RouteSelection::Auto { candidates }) => candidates.clone(),
        None => Vec::new(),
    };
    let snapshot = Snapshot {
        status: cfg.route_statuses.clone(),
        held: Vec::new(),
        spent: 0,
        overrun: req.fixture == SimulationFixture::QuotaAndBudget,
        weights: Default::default(),
    };
    let now = state.clock.now();
    let router = TaskRouter::new(&cfg.machine, &policy, &snapshot, now);
    let mut res = policy.limits.resilience.clone().unwrap_or_default();
    if !res.enabled {
        // As the recovery driver: pool-only rotation (ruling R21).
        res.allow_cross_provider = false;
        res.allow_local_fallback = false;
    }
    let reqs = Requirements {
        local_only: policy.limits.data_policy
            == rookery_core::domain::provider::DataPolicy::LocalOnly,
        input: 1024,
        output: 512,
        ..Default::default()
    };
    let task = synthetic_task(now);
    let usage = state.scheduler.health().usage();
    let mut steps = Vec::new();
    for route in candidates {
        let Some(rc) = cfg.machine.model_routes.get(&route) else {
            continue;
        };
        let Some(b) = cfg.machine.bindings.get(&rc.profile) else {
            continue;
        };
        let bucket = QuotaBucket {
            provider: b.provider,
            account: b.account_ref.clone(),
            model: None,
            scope: BucketScope::Account,
        };
        let incident = IncidentReport::new(
            FailureClass::QuotaExhausted,
            Some(bucket.clone()),
            now,
            None,
            ResetSource::Unknown,
            Confidence::Typed,
            "simulated quota exhaustion",
        );
        let mut cooldowns = state.scheduler.health().cooldowns();
        cooldowns.push(CooldownRecord {
            bucket,
            state: BucketState::Exhausted,
            until: None,
            reset_source: ResetSource::Unknown,
            last_incident: incident,
            consecutive_failures: 1,
            pause_owners: Vec::new(),
        });
        let tried = BTreeSet::from([route.clone()]);
        let decision = router.select_failover(&FailoverRequest {
            task: &task,
            role: &role,
            requirements: reqs.clone(),
            previous: &route,
            previous_quality: None,
            tried: &tried,
            cooldowns: &cooldowns,
            pools: &cfg.machine.account_pools,
            policy: &res,
            usage: &usage,
        });
        let mut reason = decision.explanation.reason.clone();
        if decision.selected.is_none() {
            for c in &decision.explanation.candidates {
                if let Some(why) = &c.rejected_reason {
                    reason.push_str(&format!("; {}: {why}", c.route));
                }
            }
        }
        steps.push(SimulatedFailover {
            exhausted: route,
            selected: decision.selected,
            tier: decision.tier,
            reason: redact(&reason).into_owned(),
        });
    }
    Ok(SimulateRecoveryResponse {
        fixture: req.fixture,
        steps,
        adapter_launches: 0,
    })
}

fn synthetic_task(now: rookery_core::timestamp::Timestamp) -> Task {
    Task {
        id: TaskId::new(),
        run_id: RunId::new(),
        plan_task: None,
        title: "simulated task".into(),
        description: "synthetic recovery fixture".into(),
        acceptance: Vec::new(),
        complexity: rookery_core::domain::provider::ComplexityBand::Simple,
        risk: rookery_core::domain::provider::RiskLevel::Low,
        family: None,
        required_capabilities: BTreeSet::new(),
        depends_on: Vec::new(),
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 1,
        escalations: 0,
        created_at: now,
        updated_at: now,
        generation: 0,
        criteria: Vec::new(),
    }
}

/// The API response for an operator recovery action.
pub(crate) fn operator_response(
    outcome: crate::recovery::OperatorOutcome,
) -> RecoveryActionResponse {
    match outcome {
        crate::recovery::OperatorOutcome::Done(o) => action_response(o),
        crate::recovery::OperatorOutcome::Started(message) => RecoveryActionResponse {
            outcome: RecoveryActionOutcome::Started,
            message,
        },
    }
}
