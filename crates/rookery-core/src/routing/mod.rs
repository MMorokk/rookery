//! Deterministic task routing. Inputs come from the daemon's authorized policy,
//! fresh probes and store snapshot. Selection grants no permission to dispatch.
mod classify;
mod failover;
mod rank;

use crate::{
    api::operator::{SimulateRoutingRequest, SimulateRoutingResponse, SimulatedRoute},
    config::{EffectivePolicy, MachineConfig, ProfileBinding, RouteSelection, RoutingStrategy},
    digest::ContentDigest,
    domain::*,
    ids::*,
    policy::PolicyEngine,
    redact::redact,
    timestamp::Timestamp,
    traits::{
        adapter::{FailureAction, FailureClass},
        store::ReservationRequest,
    },
};
pub use classify::{classify, Classification, Signals};
use failover::Rejection;
pub use failover::{FailoverDecision, FailoverRequest, QualityEvidence, RejectCode};
pub use rank::Weights;
use rank::{estimate, rank, Candidate};
use std::collections::{BTreeMap, BTreeSet};

/// Trusted per-route observations. Never deserialize from a task or manifest.
#[derive(Clone, Debug)]
pub struct Status {
    /// Digest of the binding, model and runtime at probe time.
    pub binding: ContentDigest,
    /// Successful account, model, billing and capability attestation.
    pub verification: VerificationStatus,
    /// Account currently authenticated and runtime ready.
    pub ready: bool,
    /// Completed-task and tool benchmark evidence.
    pub quality: MeasuredQuality,
    /// Predicted completion time including queueing.
    pub latency_ms: Option<u64>,
    /// Extra resource cost per thousand.
    pub pressure_permille: u16,
    /// Latest provider quota, if available.
    pub quota: Option<QuotaStatus>,
}

/// Snapshot identity to retain with a probe. Any binding change requires a new probe.
pub fn binding_digest(machine: &MachineConfig, id: &RouteId) -> Option<ContentDigest> {
    let route = machine.model_routes.get(id)?;
    let binding = machine.bindings.get(&route.profile)?;
    // A usage cap is operator policy, not route identity: changing it must
    // not invalidate probes (spec 7.8).
    let binding = &ProfileBinding {
        usage_cap: None,
        ..binding.clone()
    };
    let runtime = machine.runtimes.get(&binding.runtime)?;
    let local = route
        .model_ref
        .as_ref()
        .and_then(|m| machine.local_models.get(m));
    let default = binding
        .model_ref
        .as_ref()
        .and_then(|m| machine.local_models.get(m));
    ContentDigest::of_canonical(&(id, route, binding, runtime, local, default)).ok()
}

/// Snapshot for one decision. Consumption excludes outstanding reservations.
#[derive(Default, Debug)]
pub struct Snapshot {
    /// Probe results keyed by trusted route ID.
    pub status: BTreeMap<RouteId, Status>,
    /// Holds across all runs, including global local inference pools.
    pub held: Vec<Reservation>,
    /// Reconciled USD micros already used by this run.
    pub spent: u64,
    /// Stop dispatch until an estimate overrun has been reconciled.
    pub overrun: bool,
    /// Balanced ranking weights.
    pub weights: Weights,
}

/// Failure evidence from the daemon, never inferred from a worker's recommendation.
#[derive(Debug, Clone)]
pub struct Escalation {
    /// Previous assignment.
    pub from: RouteId,
    /// Failure category.
    pub failure: FailureClass,
    /// Diagnostic evidence to retain in the decision.
    pub evidence: String,
    /// Durable checkpoint reference.
    pub checkpoint: String,
    /// Number of previous escalations for this task.
    pub count: u32,
    /// Run permits automatic escalation.
    pub automatic: bool,
    /// Explicit operator approval of this proposed change.
    pub approved: bool,
}

/// Constraints that can only narrow an authorized role.
#[derive(Debug, Clone, Default)]
pub struct Requirements {
    /// Trusted classifier evidence.
    pub signals: Signals,
    /// Exact operator pin.
    pub pin: Option<RouteId>,
    /// Optional per-run candidate restriction.
    pub candidates: Option<BTreeSet<RouteId>>,
    /// Profiles excluded to preserve reviewer independence.
    pub exclude: BTreeSet<ProfileName>,
    /// Additional data restriction.
    pub local_only: bool,
    /// Estimated input tokens.
    pub input: u32,
    /// Upper bound on output tokens.
    pub output: u32,
    /// Tokens a turn is expected to bill, used only to size a metered
    /// spend hold (measured turns may exceed any one request). `None`:
    /// `input` and `output`. Never used for the context check.
    pub hold: Option<(u32, u32)>,
    /// Optional task deadline.
    pub deadline: Option<Timestamp>,
    /// Optional maximum tier.
    pub ceiling: Option<QualityTier>,
    /// Previous failed assignment, if any.
    pub escalation: Option<Escalation>,
    /// Operator authorized failover to a lower quality band than the
    /// previous route (spec 7.2). The task floor still applies.
    pub downgrade_authorized: bool,
}

/// A proposed dispatch. Persist the decision even on denial. Reserve the entire
/// batch atomically, then revalidate at dispatch and enforce review/approval gates.
#[derive(Debug)]
pub struct Proposal {
    /// Effective band, risk and gates.
    pub classification: Classification,
    /// Persistable explanation.
    pub decision: RouteDecision,
    /// Provisional holds for the selected worker and first turn.
    pub requests: Vec<ReservationRequest>,
}

/// A provider observation shared by every route bound to the same account.
/// Construct from trusted machine configuration, never from a worker request.
#[derive(Clone, Debug)]
pub struct QuotaWindow {
    /// Aliases bound to this provider account.
    pub routes: BTreeSet<RouteId>,
    /// Latest trusted observation for this account.
    pub status: QuotaStatus,
}

/// Authorized catalog and scheduler snapshot. Rebuild whenever inputs change.
pub struct Router<'a> {
    machine: &'a MachineConfig,
    policy: &'a EffectivePolicy,
    snapshot: &'a Snapshot,
    catalog: BTreeMap<RouteId, RouteEntry>,
    now: Timestamp,
}

impl<'a> Router<'a> {
    /// Load the machine catalog. A configuration flag cannot verify a route.
    pub fn new(
        machine: &'a MachineConfig,
        policy: &'a EffectivePolicy,
        snapshot: &'a Snapshot,
        now: Timestamp,
    ) -> Self {
        let catalog = machine
            .model_routes
            .keys()
            .filter_map(|id| {
                let status = snapshot
                    .status
                    .get(id)
                    .filter(|s| binding_digest(machine, id).as_ref() == Some(&s.binding));
                let verification =
                    status.map_or(VerificationStatus::Unverified, |s| s.verification.clone());
                let mut entry = machine.route_entry(id, verification)?;
                if let Some(s) = status {
                    entry.measured = Some(s.quality.clone());
                    entry.cost.quota = s.quota.clone();
                }
                Some((id.clone(), entry))
            })
            .collect();
        Self {
            machine,
            policy,
            snapshot,
            catalog,
            now,
        }
    }

    /// Catalog in stable order with current evidence.
    pub fn catalog(&self) -> &BTreeMap<RouteId, RouteEntry> {
        &self.catalog
    }

    /// Full ceiling for atomic route reservation. The store deducts current spend.
    pub fn ceiling(&self) -> BudgetLimits {
        BudgetLimits {
            max_spend_usd_micros: self.policy.limits.max_estimated_api_usd_micros,
            ..self.limits()
        }
    }

    /// Remaining limits for provisional selection and individual holds.
    pub fn limits(&self) -> BudgetLimits {
        BudgetLimits {
            max_workers: self.policy.limits.max_agents,
            max_spend_usd_micros: self
                .policy
                .limits
                .max_estimated_api_usd_micros
                .saturating_sub(self.snapshot.spent),
            inference_pools: self.machine.inference_pool_limits(),
        }
    }

    fn escalation_gate(&self, e: &Escalation) -> Result<(), &'static str> {
        match e.failure.permitted_action() {
            FailureAction::StopTask => return Err("stop refused task, never reroute"),
            FailureAction::PauseAccount => return Err("pause account, no automatic rotation"),
            FailureAction::Reroute | FailureAction::EscalateOrClarify => {}
            _ => return Err("pause for diagnosis or clarification"),
        }
        if e.count
            >= self
                .policy
                .routing
                .as_ref()
                .map_or(1, |p| p.max_escalations_per_task)
        {
            return Err("escalation cap reached");
        }
        if e.checkpoint.trim().is_empty() || e.evidence.trim().is_empty() {
            return Err("checkpoint and evidence required");
        }
        if !(e.approved || e.automatic && self.policy.limits.allow_auto_model_escalation) {
            return Err("escalation requires approval");
        }
        Ok(())
    }

    /// Routes sharing a subscription count against the same provider observation.
    pub fn quota_window(&self, selected: &RouteId) -> Option<QuotaWindow> {
        let entry = self.catalog.get(selected)?;
        let account = self
            .machine
            .bindings
            .get(&entry.profile)?
            .account_ref
            .as_ref()?;
        let routes = self
            .catalog
            .values()
            .filter(|other| {
                other.provider == entry.provider
                    && self
                        .machine
                        .bindings
                        .get(&other.profile)
                        .and_then(|b| b.account_ref.as_ref())
                        == Some(account)
            })
            .map(|r| r.id.clone())
            .collect();
        Some(QuotaWindow {
            routes,
            status: entry.cost.quota.clone()?,
        })
    }

    fn reservations(
        &self,
        task: &Task,
        entry: &RouteEntry,
        amount: Option<&Money>,
    ) -> Result<Vec<ReservationRequest>, String> {
        let mut kinds = vec![ReservationKind::WorkerSlot];
        if let ModelSelector::Local { model_ref } = &entry.model {
            kinds.push(ReservationKind::InferenceSlot {
                pool: model_ref.clone(),
            });
        }
        match entry.billing_mode {
            BillingMode::Api => {
                // An unreconciled overrun or an exceeded API limit stops metered
                // routes only; subscription and local routes keep working.
                if self.snapshot.overrun
                    || self.snapshot.spent > self.policy.limits.max_estimated_api_usd_micros
                {
                    return Err("reconcile spending before dispatch".into());
                }
                let amount = amount.ok_or("metered cost unknown, approval required")?;
                if !PolicyEngine::new(self.policy, self.machine)
                    .check_spend(entry.billing_mode, Some(amount), self.snapshot.spent)
                    .is_allowed()
                {
                    return Err(
                        "metered spend disabled, unsupported currency or over budget".into(),
                    );
                }
                kinds.push(ReservationKind::Spend {
                    amount: amount.clone(),
                });
            }
            BillingMode::Subscription => {
                if let Some(q) = &entry.cost.quota {
                    let window = self
                        .quota_window(&entry.id)
                        .ok_or("missing subscription account")?;
                    if !matches!(q.unit.as_str(), "requests" | "messages" | "calls")
                        || q.reported_at > self.now
                        || q.resets_at.is_some_and(|t| t <= self.now)
                    {
                        return Err("unusable quota observation".into());
                    }
                    let held = self
                        .snapshot
                        .held
                        .iter()
                        .filter(|h| {
                            h.state == ReservationState::Held
                                && h.route
                                    .as_ref()
                                    .is_some_and(|id| window.routes.contains(id))
                        })
                        .filter_map(|h| match &h.kind {
                            ReservationKind::Quota { unit, units } if *unit == q.unit => {
                                Some(*units)
                            }
                            _ => None,
                        })
                        .fold(0u64, u64::saturating_add);
                    if q.remaining.is_some_and(|n| n <= held) {
                        return Err("quota exhausted".into());
                    }
                    kinds.push(ReservationKind::Quota {
                        units: 1,
                        unit: q.unit.clone(),
                    });
                }
            }
            BillingMode::Local => {}
        }
        let limits = self.limits();
        kinds
            .into_iter()
            .map(|kind| {
                limits.admits(&self.snapshot.held, task.run_id, &kind)?;
                // A spend hold keeps the verified price it was estimated at.
                let price = matches!(kind, ReservationKind::Spend { .. })
                    .then(|| crate::budget::verified_price(entry.cost.api_price.as_ref()).cloned())
                    .flatten();
                Ok(ReservationRequest {
                    run_id: task.run_id,
                    task_id: Some(task.id),
                    route: Some(entry.id.clone()),
                    kind,
                    price,
                })
            })
            .collect()
    }

    /// Hard filters shared by normal and failover selection. `hook` adds
    /// failover filters (pins, cooldowns, caps, pool rules) after the
    /// authorization and destination checks, so a disallowed destination is
    /// always reported as such.
    #[allow(clippy::too_many_arguments)] // the hook is the eighth: failover filters
    fn qualify<'b>(
        &'b self,
        entry: &'b RouteEntry,
        task: &Task,
        role: &RoleName,
        req: &Requirements,
        class: Classification,
        amount: Option<Money>,
        hook: &dyn Fn(&RouteEntry) -> Result<(), Rejection>,
    ) -> Result<Candidate<'b>, Rejection> {
        use RejectCode as C;
        let no = |code: RejectCode, reason: &str| (code, reason.to_owned());
        let role = self
            .policy
            .roles
            .get(role)
            .ok_or_else(|| no(C::NotAuthorized, "unauthorized role"))?;
        let permitted = match &role.selection {
            RouteSelection::Fixed { profile, route } => {
                *profile == entry.profile && *route == entry.id
            }
            RouteSelection::Auto { candidates } => candidates.contains(&entry.id),
        };
        const OUTSIDE: &str = "outside role or candidate restrictions";
        if !permitted
            || self
                .policy
                .routing
                .as_ref()
                .is_some_and(|p| !p.allowed_routes.contains(&entry.id))
            || req
                .candidates
                .as_ref()
                .is_some_and(|ids| !ids.contains(&entry.id))
        {
            return Err(no(C::NotAuthorized, OUTSIDE));
        }
        if req.exclude.contains(&entry.profile) {
            return Err(no(C::ReviewIndependence, OUTSIDE));
        }
        const DESTINATION: &str = "project, billing or destination policy";
        if (req.local_only || self.policy.limits.data_policy == DataPolicy::LocalOnly)
            && !entry.is_local()
        {
            return Err(no(C::LocalOnly, DESTINATION));
        }
        if !PolicyEngine::new(self.policy, self.machine)
            .check_route(&entry.id)
            .is_allowed()
        {
            return Err(no(C::NotAuthorized, DESTINATION));
        }
        if let Some(model) = &self.machine.bindings[&entry.profile].model_ref {
            let lm = self
                .machine
                .local_models
                .get(model)
                .ok_or_else(|| no(C::NotAuthorized, "missing bound local model"))?;
            if !lm.allowed_projects.is_empty()
                && !lm.allowed_projects.contains(&self.policy.project)
            {
                return Err(no(C::NotAuthorized, "profile model project restriction"));
            }
        }
        hook(entry)?;
        if !matches!(&entry.verification,VerificationStatus::Verified{at,evidence} if !evidence.trim().is_empty() && *at<=self.now)
        {
            return Err(no(
                C::Capability,
                "unverified or changed binding, probe required",
            ));
        }
        let status = self
            .snapshot
            .status
            .get(&entry.id)
            .ok_or_else(|| no(C::Capability, "no probe"))?;
        if !status.ready {
            return Err(no(C::Capacity, "account or runtime unavailable"));
        }
        let q = &status.quality;
        if q.samples == 0
            || q.last_validated > self.now
            || !(1..=1000).contains(&q.success_permille)
            || !(1..=1000).contains(&q.tool_reliability_permille)
        {
            return Err(no(C::QualityBelowFloor, "missing or failed calibration"));
        }
        let required = match role.kind {
            RoleKind::Coordinator => ModelCapability::Coordinate,
            RoleKind::Developer | RoleKind::TestAuthor => ModelCapability::Edit,
            RoleKind::Reviewer | RoleKind::PlanReviewer => ModelCapability::Review,
        };
        if !entry.capabilities.contains(&required)
            || !task.required_capabilities.is_subset(&entry.capabilities)
        {
            return Err(no(C::Capability, "missing required capability"));
        }
        let context = req
            .input
            .checked_add(req.output)
            .ok_or_else(|| no(C::Context, "context overflow"))?;
        if context == 0 || entry.context_limit.is_none_or(|limit| context > limit) {
            return Err(no(C::Context, "insufficient verified context"));
        }
        if let Some(deadline) = req.deadline {
            if deadline <= self.now
                || status
                    .latency_ms
                    .is_none_or(|ms| u128::from(ms) > deadline.since(self.now).as_millis())
            {
                return Err(no(C::Capacity, "deadline cannot be verified"));
            }
        }
        let tier = entry.tier_for(task.family.as_deref());
        if tier < class.floor || req.ceiling.is_some_and(|max| tier > max) {
            return Err(no(C::QualityBelowFloor, "outside quality floor or ceiling"));
        }
        if let Some(e) = &req.escalation {
            let previous = self
                .catalog
                .get(&e.from)
                .ok_or_else(|| no(C::NotAuthorized, "previous assignment unavailable"))?;
            if tier <= previous.tier_for(task.family.as_deref()) {
                return Err(no(
                    C::QualityBelowFloor,
                    "escalation requires a stronger tier",
                ));
            }
        }
        let requests = self
            .reservations(task, entry, amount.as_ref())
            .map_err(|reason| {
                let code = if reason == "quota exhausted" {
                    C::Exhausted
                } else {
                    C::Budget
                };
                (code, reason)
            })?;
        Ok(Candidate {
            entry,
            status,
            estimate: amount,
            requests,
        })
    }

    /// Evaluate every route. An ineligible pin never falls back. Existing
    /// assignments stay pinned unless a checkpointed escalation is approved.
    pub fn select(&self, task: &Task, role: &RoleName, req: &Requirements) -> Proposal {
        let team = self.policy.routing.as_ref();
        let class = classify(
            &format!(
                "{} {} {}",
                task.title,
                task.description,
                task.acceptance.join(" ")
            ),
            req.signals,
            Some((task.complexity, task.risk)),
            team,
        );
        let strategy = team.map_or(RoutingStrategy::CostFirst, |p| p.strategy);
        let fixed = self
            .policy
            .roles
            .get(role)
            .and_then(|r| match &r.selection {
                RouteSelection::Fixed { route, .. } => Some(route),
                _ => None,
            });
        let pin = req.pin.as_ref().or(fixed);
        let mut decision = RouteDecision {
            run_id: task.run_id,
            task_id: task.id,
            policy_version: self.policy.version.clone(),
            selected: None,
            reason: String::new(),
            candidates: Vec::new(),
            escalated_from: req.escalation.as_ref().map(|e| e.from.clone()),
            pinned: pin.is_some(),
            decided_at: self.now,
        };
        let mut candidates = Vec::new();
        for entry in self.catalog.values() {
            let (hold_in, hold_out) = req.hold.unwrap_or((req.input, req.output));
            let amount = estimate(entry, hold_in, hold_out);
            let rejection =
                match self.qualify(entry, task, role, req, class, amount.clone(), &|_| Ok(())) {
                    Ok(c) => {
                        candidates.push(c);
                        None
                    }
                    Err(rejection) => Some(rejection),
                };
            let (code, rejected_reason) = rejection.unzip();
            decision.candidates.push(CandidateEvaluation {
                route: entry.id.clone(),
                tier: entry.tier_for(task.family.as_deref()),
                eligible: rejected_reason.is_none(),
                rejected_reason,
                estimated_cost: amount,
                relative_cost: entry.cost.relative_cost,
                code,
            });
        }
        let mut requests = Vec::new();
        let mut reason = format!("{:?} {:?}, floor {:?}", class.band, class.risk, class.floor);
        if let Some(id) = pin {
            reason.push_str(&format!(", pin {id}"));
        }
        let mut gate = Ok(());
        if let Some(e) = &req.escalation {
            reason.push_str(&format!(
                ", {:?} from {} checkpoint {} evidence {}",
                e.failure,
                e.from,
                redact(&e.checkpoint),
                redact(&e.evidence)
            ));
            gate = self.escalation_gate(e);
            if task.route.as_ref() != Some(&e.from) || task.escalations != e.count {
                gate = Err("stale escalation");
            }
        }
        if task.state != TaskState::Queued {
            gate = Err("task must be queued");
        }
        if req.signals.tool_sufficient {
            gate = Err("use deterministic tool without inference");
        }
        if strategy == RoutingStrategy::Pinned && pin.is_none() {
            gate = Err("explicit pin required");
        }
        if let Err(message) = gate {
            reason.push_str(&format!(", {message}"));
        } else {
            let mode = rank(&mut candidates, strategy, self.snapshot.weights);
            let prior = task.route.as_ref().filter(|_| req.escalation.is_none());
            let winner = candidates.iter().find(|c| {
                pin.is_none_or(|id| *id == c.entry.id) && prior.is_none_or(|id| *id == c.entry.id)
            });
            if let Some(c) = winner {
                decision.selected = Some(c.entry.id.clone());
                requests = c.requests.clone();
                reason.push_str(&format!(
                    ", {mode}, selected {} ({}, {}, {:?})",
                    c.entry.id, c.entry.profile, c.entry.billing_mode, c.entry.model
                ));
            } else {
                reason.push_str(", no qualified assignment");
            }
            for c in &candidates {
                reason.push_str(&format!(
                    "; {} success {}‰ tools {}‰ latency {:?} ms pressure {}‰",
                    c.entry.id,
                    c.status.quality.success_permille,
                    c.status.quality.tool_reliability_permille,
                    c.status.latency_ms,
                    c.status.pressure_permille
                ));
            }
        }
        decision.reason = redact(&reason).into_owned();
        Proposal {
            classification: class,
            decision,
            requests,
        }
    }

    /// Simulate independent tasks against one snapshot without inference or writes.
    pub fn simulate(
        &self,
        request: &SimulateRoutingRequest,
        role: &RoleName,
        req: &Requirements,
    ) -> Result<SimulateRoutingResponse, &'static str> {
        if request.project != self.policy.project || request.team != self.policy.team {
            return Err("simulation policy mismatch");
        }
        let simulate_one = |plan: Option<&PlanTask>| {
            let task = Task {
                id: TaskId::new(),
                run_id: RunId::new(),
                plan_task: plan.map(|p| p.key.clone()),
                title: plan.map_or_else(|| request.goal.clone(), |p| p.title.clone()),
                description: plan.map(|p| p.description.clone()).unwrap_or_default(),
                acceptance: plan
                    .map(|p| p.acceptance_checks.clone())
                    .unwrap_or_default(),
                complexity: plan.map_or(ComplexityBand::Simple, |p| p.complexity),
                risk: plan.map_or(RiskLevel::Low, |p| p.risk),
                family: plan.and_then(|p| p.family.clone()),
                required_capabilities: plan
                    .map(|p| p.required_capabilities.clone())
                    .unwrap_or_default(),
                depends_on: vec![],
                state: TaskState::Queued,
                assigned_worker: None,
                route: None,
                attempts: 0,
                escalations: 0,
                created_at: self.now,
                updated_at: self.now,
                generation: 0,
                criteria: Vec::new(),
            };
            let Proposal {
                classification,
                decision,
                ..
            } = self.select(&task, role, req);
            SimulatedRoute {
                task: redact(&task.title).into_owned(),
                complexity: classification.band,
                risk: classification.risk,
                selected: decision.selected,
                reason: decision.reason,
                candidates: decision.candidates,
            }
        };
        let results = if request.tasks.is_empty() {
            vec![simulate_one(None)]
        } else {
            request
                .tasks
                .iter()
                .map(|p| simulate_one(Some(p)))
                .collect()
        };
        Ok(SimulateRoutingResponse { results })
    }
}
