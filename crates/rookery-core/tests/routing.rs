//! Synthetic, offline routing acceptance fixtures (spec 6.10.5).
mod common;
use common::*;
use rookery_core::{
    api::operator::SimulateRoutingRequest,
    config::{authorize, EffectivePolicy, MachineConfig, RoutingStrategy},
    domain::*,
    ids::*,
    routing::*,
    timestamp::Timestamp,
    traits::adapter::FailureClass,
};

const SMALL: &str = "qwen-economy";
const MID: &str = "gemini-standard";
const LARGE: &str = "codex-premium";
fn now() -> Timestamp {
    Timestamp::from_unix_millis(100).unwrap()
}

struct Fixture {
    machine: MachineConfig,
    policy: EffectivePolicy,
    snapshot: Snapshot,
    task: Task,
    req: Requirements,
}
impl Fixture {
    fn new() -> Self {
        let mut machine = machine();
        let mut workspace = workspace_with_presets();
        for policy in [
            workspace.projects.get_mut(&id("demo")).unwrap(),
            machine.projects.get_mut(&id("demo")).unwrap(),
        ] {
            policy.allowed_billing_modes.push(BillingMode::Api);
            policy.max_estimated_api_usd_micros = 100;
        }
        let mut snapshot = Snapshot::default();
        for (route, r) in &mut machine.model_routes {
            r.capabilities.insert(ModelCapability::Edit);
            r.context_limit = Some(if route == &id(SMALL) { 1024 } else { 8192 });
            if r.model_id.is_some() {
                r.model_id = Some(format!("test-{route}"));
            }
        }
        for route in machine.model_routes.keys() {
            snapshot.status.insert(
                route.clone(),
                Status {
                    binding: binding_digest(&machine, route).unwrap(),
                    verification: VerificationStatus::Verified {
                        at: now(),
                        evidence: "fixture probe v1".into(),
                    },
                    ready: true,
                    quality: MeasuredQuality {
                        success_permille: 900,
                        tool_reliability_permille: 950,
                        samples: 100,
                        last_validated: now(),
                    },
                    latency_ms: Some(50),
                    pressure_permille: 0,
                    quota: None,
                },
            );
        }
        let policy = authorize(&workspace, &machine, &id("demo"), &id("adaptive")).unwrap();
        let task = Task {
            id: TaskId::new(),
            run_id: RunId::new(),
            plan_task: None,
            title: "Update documentation".into(),
            description: String::new(),
            acceptance: vec!["check links".into()],
            complexity: ComplexityBand::Simple,
            risk: RiskLevel::Low,
            family: None,
            required_capabilities: Default::default(),
            depends_on: vec![],
            state: TaskState::Queued,
            assigned_worker: None,
            route: None,
            attempts: 0,
            escalations: 0,
            created_at: now(),
            updated_at: now(),
            generation: 0,
            criteria: Vec::new(),
        };
        Self {
            machine,
            policy,
            snapshot,
            task,
            req: Requirements {
                input: 100,
                output: 100,
                ..Default::default()
            },
        }
    }
    fn router(&self) -> Router<'_> {
        Router::new(&self.machine, &self.policy, &self.snapshot, now())
    }
    fn select(&self) -> Proposal {
        self.router().select(&self.task, &id("worker"), &self.req)
    }
    fn expect(&self, winner: Option<&str>) {
        let proposal = self.select();
        assert_eq!(
            proposal.decision.selected,
            winner.map(id),
            "{:?}",
            proposal.decision
        );
        assert_eq!(proposal.requests.is_empty(), winner.is_none());
    }
    fn status(&mut self, route: &str) -> &mut Status {
        self.snapshot.status.get_mut(&id(route)).unwrap()
    }
    fn reprobe(&mut self, route: &str) {
        self.status(route).binding = binding_digest(&self.machine, &id(route)).unwrap();
    }
    fn escalate(&mut self, failure: FailureClass) {
        self.task.route = Some(id(SMALL));
        self.req.escalation = Some(Escalation {
            from: id(SMALL),
            failure,
            evidence: "tool schema mismatch".into(),
            checkpoint: "patch-7".into(),
            count: 0,
            automatic: false,
            approved: true,
        });
    }
}
#[test]
fn least_cost_documentation_and_long_mechanical_test_stay_economical() {
    let mut f = Fixture::new();
    f.expect(Some(SMALL));
    f.task.title = "Mechanical formatting and unit tests".repeat(900);
    f.expect(Some(SMALL));
    assert!(matches!(
        f.select().requests[1].kind,
        ReservationKind::InferenceSlot { .. }
    ));
    f.req.signals.tool_sufficient = true;
    f.expect(None);
}
#[test]
fn ambiguous_multi_system_and_one_line_authorization_require_premium() {
    let mut f = Fixture::new();
    f.task.title = "Ambiguous multi-system race condition".into();
    f.expect(Some(LARGE));
    f.task.title = "Fix authorization".into();
    f.expect(Some(LARGE));
    let c = f.select().classification;
    assert!(c.review && c.approval);
    f.status(LARGE).ready = false;
    f.expect(None);
}
#[test]
fn context_tools_pins_and_unverified_routes_fail_closed() {
    let mut f = Fixture::new();
    f.req.input = 1500;
    f.expect(Some(MID));
    f.req.pin = Some(id(SMALL));
    f.expect(None);
    f.req.input = 100;
    f.task.required_capabilities.insert(ModelCapability::Images);
    f.expect(None);
    f.task.required_capabilities.clear();
    f.machine.model_routes.get_mut(&id(SMALL)).unwrap().verified = true;
    f.expect(None);
    f.reprobe(SMALL);
    f.status(SMALL).verification = VerificationStatus::Unverified;
    f.expect(None);
    f.req.pin = Some(id(LARGE));
    f.expect(Some(LARGE));
    assert!(f.select().decision.pinned);
    f.req.local_only = true;
    f.expect(None);
}
#[test]
fn local_only_outage_retry_and_escalation_never_leave_the_machine() {
    let mut f = Fixture::new();
    f.policy.limits.data_policy = DataPolicy::LocalOnly;
    f.expect(Some(SMALL));
    f.status(SMALL).ready = false;
    f.expect(None);
    f.task.attempts = 1;
    f.expect(None);
    f.escalate(FailureClass::ContextOverflow);
    f.expect(None);
}
#[test]
fn quota_refusal_and_unknown_denials_never_rotate_accounts() {
    let mut f = Fixture::new();
    f.task.route = Some(id(MID));
    f.status(MID).quota = Some(QuotaStatus {
        remaining: Some(0),
        unit: "calls".into(),
        resets_at: None,
        reported_at: now(),
    });
    f.expect(None);
    for failure in [
        FailureClass::QuotaExhausted,
        FailureClass::AuthRequired,
        FailureClass::ContentRefusal,
        FailureClass::AmbiguousDenial,
    ] {
        f.escalate(failure);
        f.expect(None);
    }
}
#[test]
fn escalation_requires_checkpoint_evidence_permission_and_remaining_budget() {
    let mut f = Fixture::new();
    f.req.signals.failures = 1;
    f.expect(Some(SMALL));
    f.escalate(FailureClass::MalformedToolCall);
    f.expect(Some(MID));
    let decision = f.select().decision;
    assert!(
        decision.reason.contains("patch-7") && decision.reason.contains("tool schema mismatch")
    );
    assert_eq!(decision.escalated_from, Some(id(SMALL)));
    f.req.escalation.as_mut().unwrap().approved = false;
    f.expect(None);
    f.escalate(FailureClass::ContextOverflow);
    f.req.escalation.as_mut().unwrap().checkpoint.clear();
    f.expect(None);
    f.escalate(FailureClass::ContextOverflow);
    // An unreconciled spend overrun stops metered routes only (ruling R31):
    // this escalation is not metered, so it is not gated on spending.
    f.snapshot.overrun = true;
    f.expect(Some(MID));
    f.snapshot.overrun = false;
    f.expect(Some(MID));
    f.req.escalation.as_mut().unwrap().count = 1;
    f.task.escalations = 1;
    f.expect(None);
    assert!(f.select().decision.reason.contains("cap reached"));
}
#[test]
fn unknown_paid_cost_rejected_estimated_spend_distinct_from_observed() {
    let mut f = Fixture::new();
    f.req.pin = Some(id(MID));
    f.machine
        .model_routes
        .get_mut(&id(MID))
        .unwrap()
        .billing_mode = BillingMode::Api;
    f.reprobe(MID);
    f.expect(None);
    f.machine.model_routes.get_mut(&id(MID)).unwrap().api_price = Some(ApiPrice {
        currency: Currency::usd(),
        input_micros_per_mtok: 200_000,
        output_micros_per_mtok: 300_001,
        as_of: "2026-01-01".into(),
        provenance: "fixture".into(),
    });
    f.reprobe(MID);
    f.expect(Some(MID));
    assert_eq!(
        f.select().requests[1].kind,
        ReservationKind::Spend {
            amount: Money::usd_micros(51)
        }
    );
    f.snapshot.spent = 50;
    f.expect(None);
    // An overrun blocks the metered route even with room left.
    f.snapshot.spent = 0;
    f.snapshot.overrun = true;
    f.expect(None);
    f.snapshot.overrun = false;
    f.expect(Some(MID));
}
#[test]
fn held_machine_wide_compute_and_run_worker_slots_survive_snapshot_replay() {
    let mut f = Fixture::new();
    let hold = Reservation {
        price: None,
        id: ReservationId::new(),
        run_id: RunId::new(),
        task_id: None,
        route: Some(id(SMALL)),
        kind: f.select().requests[1].kind.clone(),
        state: ReservationState::Held,
        created_at: now(),
        updated_at: now(),
    };
    let serialized = serde_json::to_string(&hold).unwrap();
    f.snapshot
        .held
        .push(serde_json::from_str(&serialized).unwrap());
    f.expect(Some(MID));
    f.snapshot.held[0].state = ReservationState::Released;
    f.expect(Some(SMALL));
    f.policy.limits.max_agents = 1;
    f.snapshot.held[0].run_id = f.task.run_id;
    f.snapshot.held[0].kind = ReservationKind::WorkerSlot;
    f.snapshot.held[0].state = ReservationState::Held;
    f.expect(None);
}
#[test]
fn strategy_quality_retry_pressure_balance_fallback_and_stable_ties() {
    let mut f = Fixture::new();
    f.status(SMALL).quality.success_permille = 300;
    f.expect(Some(MID));
    f.status(SMALL).quality.success_permille = 900;
    f.status(LARGE).quality.success_permille = 950;
    f.policy.routing.as_mut().unwrap().strategy = RoutingStrategy::QualityFirst;
    f.expect(Some(LARGE));
    f.policy.routing.as_mut().unwrap().strategy = RoutingStrategy::Balanced;
    f.snapshot.weights = Weights(0, 0, 1);
    f.expect(Some(LARGE));
    f.status(LARGE).latency_ms = None;
    f.expect(Some(SMALL));
    assert!(f.select().decision.reason.contains("reduced confidence"));
    f.status(LARGE).latency_ms = Some(50);
    f.status(LARGE).quality.success_permille = 900;
    f.policy.routing.as_mut().unwrap().strategy = RoutingStrategy::CostFirst;
    for name in [SMALL, MID, LARGE] {
        f.machine
            .model_routes
            .get_mut(&id(name))
            .unwrap()
            .relative_cost = Some(1);
        f.reprobe(name);
    }
    f.expect(Some(LARGE));
}
#[test]
fn simulation_is_repeatable_and_bound_to_policy() {
    let f = Fixture::new();
    let mut request = SimulateRoutingRequest {
        project: id("demo"),
        team: id("adaptive"),
        goal: "Documentation".into(),
        tasks: vec![],
    };
    let simulate = |r: &SimulateRoutingRequest| f.router().simulate(r, &id("worker"), &f.req);
    let response = simulate(&request).unwrap();
    assert_eq!(response.results[0].selected, Some(id(SMALL)));
    assert_eq!(response, simulate(&request).unwrap());
    request.project = id("private-demo");
    assert!(simulate(&request).is_err());
}

#[test]
fn unknown_context_and_unmeasured_demand_block_dispatch() {
    let mut f = Fixture::new();
    f.req = Requirements::default();
    f.expect(None);
    f.req.input = 1;
    f.req.pin = Some(id(MID));
    f.machine
        .model_routes
        .get_mut(&id(MID))
        .unwrap()
        .context_limit = None;
    f.reprobe(MID);
    f.expect(None);
}
