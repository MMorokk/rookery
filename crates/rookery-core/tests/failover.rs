//! Failover selection and pool ordering (resilience plan Task 5; spec 7.2,
//! 7.7, 7.8). Synthetic, offline fixtures built on the example config.
mod common;
use common::*;
use proptest::prelude::*;
use rookery_core::{
    config::{
        authorize, AccountPool, EffectivePolicy, MachineConfig, ProfileBinding, ResiliencePolicy,
        RouteConfig, RouteSelection, UsageCap,
    },
    domain::*,
    ids::*,
    resilience::{
        AccountUsage, BucketScope, BucketState, Confidence, CooldownRecord, IncidentReport,
        QuotaBucket, ResetSource, SwitchTier,
    },
    routing::*,
    timestamp::Timestamp,
    traits::adapter::FailureClass,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const OPUS_A: &str = "opus-a";
const OPUS_B: &str = "opus-b";
const OPUS_C: &str = "opus-c";
const CLAUDE: &str = "claude-premium";
const CODEX: &str = "codex-premium";
const GEMINI_PRO: &str = "gemini-premium";
const GEMINI: &str = "gemini-standard";
const QWEN: &str = "qwen-economy";

fn now() -> Timestamp {
    Timestamp::from_unix_millis(1_000_000).unwrap()
}
fn hour() -> Timestamp {
    now().add(Duration::from_secs(3600))
}

struct F {
    machine: MachineConfig,
    policy: EffectivePolicy,
    snapshot: Snapshot,
    task: Task,
    req: Requirements,
    previous: RouteId,
    previous_quality: Option<QualityEvidence>,
    tried: BTreeSet<RouteId>,
    cooldowns: Vec<CooldownRecord>,
    pools: BTreeMap<PoolName, AccountPool>,
    resilience: ResiliencePolicy,
    usage: BTreeMap<ProfileName, AccountUsage>,
}

fn claude_binding(account: &str) -> ProfileBinding {
    ProfileBinding {
        provider: ProviderKind::Claude,
        harness: HarnessKind::ClaudeCode,
        runtime: id("isolated-claude"),
        account_ref: Some(id(account)),
        model_ref: None,
        default_route: None,
        executable: None,
        usage_cap: None,
    }
}

fn route(profile: &str, model: &str, tier: QualityTier, cost: u32) -> RouteConfig {
    RouteConfig {
        profile: id(profile),
        model_id: Some(model.into()),
        model_ref: None,
        tier,
        billing_mode: BillingMode::Subscription,
        relative_cost: Some(cost),
        verified: false,
        capabilities: Default::default(),
        context_limit: None,
        api_price: None,
        task_family_tiers: Default::default(),
        allowed_projects: vec![],
    }
}

/// Catalog: a three-account Claude pool on one model, the example routes and
/// a cheap premium Gemini route. `order` permutes catalog/status insertion.
fn fixture_ordered(order: Option<&[usize]>) -> F {
    let mut machine = machine();
    for (p, a) in [
        ("claude-a", "acct-a"),
        ("claude-b", "acct-b"),
        ("claude-c", "acct-c"),
    ] {
        machine.bindings.insert(id(p), claude_binding(a));
    }
    let mut routes: Vec<(RouteId, RouteConfig)> = std::mem::take(&mut machine.model_routes)
        .into_iter()
        .collect();
    for (r, p) in [
        (OPUS_A, "claude-a"),
        (OPUS_B, "claude-b"),
        (OPUS_C, "claude-c"),
    ] {
        routes.push((id(r), route(p, "claude-opus", QualityTier::Premium, 3)));
    }
    routes.push((
        id(GEMINI_PRO),
        route("google-lab", "gemini-pro", QualityTier::Premium, 1),
    ));
    for (rid, r) in &mut routes {
        r.capabilities.insert(ModelCapability::Edit);
        r.context_limit = Some(8192);
        if r.model_id.as_deref().is_some_and(|m| m.starts_with('<')) {
            r.model_id = Some(format!("test-{rid}"));
        }
        if rid == &id::<RouteId>(CODEX) {
            r.relative_cost = Some(10);
        }
    }
    let idx: Vec<usize> = order.map_or_else(|| (0..routes.len()).collect(), <[usize]>::to_vec);
    for i in &idx {
        let (rid, r) = routes[*i].clone();
        machine.model_routes.insert(rid, r);
    }
    let all_routes: Vec<RouteId> = machine.model_routes.keys().cloned().collect();
    let all_profiles: Vec<ProfileName> = machine.bindings.keys().cloned().collect();
    let policy = {
        let workspace = workspace_with_presets();
        let mut p = authorize(&workspace, &machine, &id("demo"), &id("adaptive")).unwrap();
        p.limits.allowed_routes = all_routes.clone();
        p.limits.allowed_profiles = all_profiles;
        p.routing.as_mut().unwrap().allowed_routes = all_routes.clone();
        p.roles
            .get_mut(&id::<RoleName>("worker"))
            .unwrap()
            .selection = RouteSelection::Auto {
            candidates: all_routes.clone(),
        };
        p
    };
    let mut snapshot = Snapshot::default();
    for i in &idx {
        let rid = &routes[*i].0;
        snapshot.status.insert(
            rid.clone(),
            Status {
                binding: binding_digest(&machine, rid).unwrap(),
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
    let pool = AccountPool {
        provider: ProviderKind::Claude,
        members: vec![id("claude-a"), id("claude-b"), id("claude-c")],
        switch_threshold: 0.98,
        in_session: true,
        terms_acknowledged: true,
    };
    let pools = BTreeMap::from([(id::<PoolName>("claude-pool"), pool.clone())]);
    machine.account_pools = pools.clone();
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
        route: Some(id(OPUS_A)),
        attempts: 0,
        escalations: 0,
        created_at: now(),
        updated_at: now(),
        generation: 0,
        criteria: Vec::new(),
    };
    F {
        machine,
        policy,
        snapshot,
        task,
        req: Requirements {
            input: 100,
            output: 100,
            ..Default::default()
        },
        previous: id(OPUS_A),
        previous_quality: None,
        tried: BTreeSet::from([id(OPUS_A)]),
        cooldowns: vec![cool(ProviderKind::Claude, "acct-a", BucketState::Exhausted)],
        pools,
        resilience: ResiliencePolicy {
            enabled: true,
            ..Default::default()
        },
        usage: BTreeMap::new(),
    }
}

fn fixture() -> F {
    fixture_ordered(None)
}

fn cool(provider: ProviderKind, account: &str, state: BucketState) -> CooldownRecord {
    cool_until(provider, account, None, state, Some(hour()))
}

fn cool_until(
    provider: ProviderKind,
    account: &str,
    model: Option<&str>,
    state: BucketState,
    until: Option<Timestamp>,
) -> CooldownRecord {
    let bucket = QuotaBucket {
        provider,
        account: Some(id(account)),
        model: model.map(str::to_owned),
        scope: if model.is_some() {
            BucketScope::Model
        } else {
            BucketScope::Account
        },
    };
    CooldownRecord {
        bucket: bucket.clone(),
        state,
        until,
        reset_source: ResetSource::Unknown,
        last_incident: IncidentReport::new(
            FailureClass::QuotaExhausted,
            Some(bucket),
            now(),
            until,
            ResetSource::Unknown,
            Confidence::Typed,
            "quota exhausted",
        ),
        consecutive_failures: 1,
        pause_owners: Vec::new(),
    }
}

impl F {
    fn run(&self) -> FailoverDecision {
        let router = Router::new(&self.machine, &self.policy, &self.snapshot, now());
        let role: RoleName = id("worker");
        router.select_failover(&FailoverRequest {
            task: &self.task,
            role: &role,
            requirements: self.req.clone(),
            previous: &self.previous,
            previous_quality: self.previous_quality,
            tried: &self.tried,
            cooldowns: &self.cooldowns,
            pools: &self.pools,
            policy: &self.resilience,
            usage: &self.usage,
        })
    }
    fn expect(&self, winner: Option<&str>, tier: SwitchTier) -> FailoverDecision {
        let d = self.run();
        assert_eq!(d.selected, winner.map(id), "{:#?}", d.explanation);
        assert_eq!(d.explanation.selected, d.selected);
        if winner.is_some() {
            assert_eq!(d.tier, tier, "{:#?}", d.explanation);
        }
        d
    }
    fn status(&mut self, r: &str) -> &mut Status {
        self.snapshot.status.get_mut(&id::<RouteId>(r)).unwrap()
    }
    fn used(&mut self, profile: &str, fraction: Option<f64>) {
        self.usage.insert(
            id(profile),
            AccountUsage {
                used_fraction: fraction,
                observed_at: now(),
            },
        );
    }
    fn cap(&mut self, profile: &str, max_fraction: f64, allow_unknown_usage: bool) {
        self.machine
            .bindings
            .get_mut(&id::<ProfileName>(profile))
            .unwrap()
            .usage_cap = Some(UsageCap {
            max_fraction,
            allow_unknown_usage,
        });
    }
    /// Failing over away from the unpooled `claude-premium` route.
    fn leave_unpooled_route(&mut self) {
        self.pools.clear();
        self.machine.account_pools.clear();
        self.previous = id(CLAUDE);
        self.task.route = Some(id(CLAUDE));
        self.tried = BTreeSet::from([id(CLAUDE)]);
        self.cooldowns = vec![cool(
            ProviderKind::Claude,
            "personal-claude",
            BucketState::Exhausted,
        )];
    }
}

fn code(d: &FailoverDecision, r: &str) -> Option<RejectCode> {
    let c = d
        .explanation
        .candidates
        .iter()
        .find(|c| c.route == id::<RouteId>(r))
        .unwrap_or_else(|| panic!("{r} not evaluated"));
    assert_eq!(c.eligible, c.code.is_none(), "{c:?}");
    c.code
}

#[test]
fn failover_prefers_higher_success_over_cheaper() {
    let mut f = fixture();
    f.leave_unpooled_route();
    f.previous_quality = Some(QualityEvidence {
        band: QualityTier::Premium,
        success_rate_bp: Some(9200),
        benchmark_version: None,
    });
    f.status(CODEX).quality.success_permille = 930;
    f.status(GEMINI_PRO).quality.success_permille = 880;
    // Codex costs 10, Gemini 1: the smallest shortfall wins regardless of cost.
    let d = f.expect(Some(CODEX), SwitchTier::Provider);
    assert!(!d.explanation.reason.contains("limited confidence"));
    // Evidence on another benchmark version is not comparable: the rate key is
    // skipped, the cheaper route wins and the decision says so.
    f.previous_quality.as_mut().unwrap().benchmark_version = Some(7);
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert!(d.explanation.reason.contains("limited confidence"));
}

#[test]
fn failover_excludes_cooling_buckets() {
    let mut f = fixture();
    f.leave_unpooled_route();
    f.cooldowns.extend([
        cool(
            ProviderKind::Codex,
            "personal-codex",
            BucketState::CoolingDown,
        ),
        cool_until(
            ProviderKind::Google,
            "personal-google",
            Some("gemini-pro"),
            BucketState::Exhausted,
            None,
        ),
    ]);
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, CODEX), Some(RejectCode::CoolingDown));
    assert_eq!(code(&d, GEMINI_PRO), Some(RejectCode::Exhausted));
    // A model-scoped bucket does not cover the account's other models.
    assert_ne!(code(&d, GEMINI), Some(RejectCode::Exhausted));
    assert_eq!(code(&d, CLAUDE), Some(RejectCode::Exhausted));
    // An open circuit excludes too.
    f.cooldowns[1].state = BucketState::CircuitOpen;
    f.cooldowns[1].until = None;
    assert_eq!(code(&f.run(), CODEX), Some(RejectCode::CoolingDown));
    // A cooldown that has ended no longer excludes the route.
    f.cooldowns[1].state = BucketState::CoolingDown;
    f.cooldowns[1].until = Timestamp::from_unix_millis(999_000);
    f.expect(Some(CODEX), SwitchTier::Provider);
}

#[test]
fn pool_member_with_more_headroom_wins() {
    let mut f = fixture();
    f.used("claude-b", Some(0.88));
    f.used("claude-c", Some(0.58));
    f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
    f.used("claude-b", Some(0.38));
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    // Equal headroom falls back to pool priority order.
    f.used("claude-c", Some(0.38));
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    f.pools
        .get_mut(&id::<PoolName>("claude-pool"))
        .unwrap()
        .members = vec![id("claude-a"), id("claude-c"), id("claude-b")];
    f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
}

#[test]
fn headroom_measured_against_cap() {
    let mut f = fixture();
    f.used("claude-b", Some(0.5));
    f.used("claude-c", Some(0.7));
    // Uncapped, B has 0.48 left against the 0.98 threshold and wins.
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    // Capped at 0.6, B has 0.1 left; C has 0.28 and wins.
    f.cap("claude-b", 0.6, false);
    f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
}

#[test]
fn capped_account_at_cap_rejected_operator_cap() {
    let mut f = fixture();
    f.cap("claude-b", 0.6, false);
    f.used("claude-b", Some(0.6));
    f.used("claude-c", Some(0.98));
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::OperatorCap));
    assert_eq!(code(&d, OPUS_C), Some(RejectCode::OperatorCap));
    // Unpooled capped route.
    f.leave_unpooled_route();
    f.status(CODEX).quality.success_permille = 990;
    f.previous_quality = Some(QualityEvidence {
        band: QualityTier::Premium,
        success_rate_bp: Some(9900),
        benchmark_version: None,
    });
    f.expect(Some(CODEX), SwitchTier::Provider);
    f.machine
        .bindings
        .get_mut(&id::<ProfileName>("codex-lab"))
        .unwrap()
        .usage_cap = Some(UsageCap {
        max_fraction: 0.5,
        allow_unknown_usage: false,
    });
    f.used("codex-lab", Some(0.5));
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, CODEX), Some(RejectCode::OperatorCap));
    f.used("codex-lab", Some(0.4));
    f.expect(Some(CODEX), SwitchTier::Provider);
}

#[test]
fn capped_unknown_usage_rejected_unless_allowed() {
    let mut f = fixture();
    f.cooldowns
        .push(cool(ProviderKind::Claude, "acct-c", BucketState::Exhausted));
    f.cap("claude-b", 0.9, false);
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::CapUnenforceable));
    // An explicit `None` is unknown too.
    f.used("claude-b", None);
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::CapUnenforceable));
    // Best-effort opt-in makes it eligible.
    f.cap("claude-b", 0.9, true);
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    // ... but below any member with known headroom, even a small one.
    f.cooldowns.pop();
    f.used("claude-c", Some(0.85));
    f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
    // The same holds for an uncapped member with unknown usage.
    f.machine
        .bindings
        .get_mut(&id::<ProfileName>("claude-b"))
        .unwrap()
        .usage_cap = None;
    f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
    // A capped route outside any pool is held to the same rule.
    f.leave_unpooled_route();
    f.cap("claude-b", 0.9, false);
    f.machine
        .bindings
        .get_mut(&id::<ProfileName>("google-lab"))
        .unwrap()
        .usage_cap = Some(UsageCap {
        max_fraction: 0.9,
        allow_unknown_usage: false,
    });
    let d = f.expect(Some(CODEX), SwitchTier::Provider);
    assert_eq!(code(&d, GEMINI_PRO), Some(RejectCode::CapUnenforceable));
}

#[test]
fn pool_exhausted_falls_to_provider_tier() {
    let mut f = fixture();
    f.cooldowns.extend([
        cool(ProviderKind::Claude, "acct-b", BucketState::Exhausted),
        cool(ProviderKind::Claude, "acct-c", BucketState::CoolingDown),
    ]);
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::Exhausted));
    assert_eq!(code(&d, OPUS_C), Some(RejectCode::CoolingDown));
    // An account of the same provider outside the pool is never used.
    assert_eq!(code(&d, CLAUDE), Some(RejectCode::NotAuthorized));
    // Cross-provider failover off: only a local route could qualify, and the
    // local economy route needs a downgrade authorization.
    f.resilience.allow_cross_provider = false;
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, GEMINI_PRO), Some(RejectCode::NotAuthorized));
    assert_eq!(code(&d, QWEN), Some(RejectCode::QualityBelowFloor));
    f.req.downgrade_authorized = true;
    f.expect(Some(QWEN), SwitchTier::Provider);
    f.resilience.allow_local_fallback = false;
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, QWEN), Some(RejectCode::NotAuthorized));
}

#[test]
fn no_pool_never_selects_same_provider_other_account() {
    let mut f = fixture();
    f.pools.clear();
    f.machine.account_pools.clear();
    // Make the other Claude accounts the cheapest, best measured routes.
    for r in [OPUS_B, OPUS_C] {
        f.status(r).quality.success_permille = 999;
    }
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    for r in [OPUS_B, OPUS_C, CLAUDE] {
        assert_eq!(code(&d, r), Some(RejectCode::NotAuthorized), "{r}");
    }
    f.cooldowns.extend([
        cool(
            ProviderKind::Codex,
            "personal-codex",
            BucketState::Exhausted,
        ),
        cool(
            ProviderKind::Google,
            "personal-google",
            BucketState::Exhausted,
        ),
    ]);
    let d = f.expect(None, SwitchTier::Provider);
    assert!(d.selected.is_none());
}

#[test]
fn pool_switch_respects_local_only_and_strict_pin() {
    let mut f = fixture();
    f.status(QWEN).ready = false;
    f.req.local_only = true;
    let d = f.expect(None, SwitchTier::Provider);
    for r in [OPUS_B, OPUS_C, CODEX, GEMINI_PRO] {
        assert_eq!(code(&d, r), Some(RejectCode::LocalOnly), "{r}");
    }
    assert!(!d.explanation.reason.is_empty());
    f.req.local_only = false;
    f.policy.limits.data_policy = DataPolicy::LocalOnly;
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::LocalOnly));
    f.policy.limits.data_policy = DataPolicy::Hybrid;
    // A strict pin blocks every switch, pool or not, with a visible reason.
    f.req.pin = Some(id(OPUS_A));
    let d = f.run();
    assert_eq!(d.selected, None);
    assert_eq!(d.tier, SwitchTier::SameRoute);
    assert!(d.explanation.pinned);
    assert!(d.explanation.reason.contains("strict pin"), "{d:#?}");
    for r in [OPUS_B, OPUS_C, GEMINI_PRO] {
        assert_eq!(code(&d, r), Some(RejectCode::StrictPin), "{r}");
    }
    f.resilience.respect_strict_pins = false;
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
}

#[test]
fn disallowed_destination_never_ranked() {
    let mut f = fixture();
    f.leave_unpooled_route();
    f.status(CODEX).quality.success_permille = 999;
    f.previous_quality = Some(QualityEvidence {
        band: QualityTier::Premium,
        success_rate_bp: Some(9990),
        benchmark_version: None,
    });
    f.expect(Some(CODEX), SwitchTier::Provider);
    f.policy
        .limits
        .allowed_routes
        .retain(|r| r != &id::<RouteId>(CODEX));
    let d = f.expect(Some(GEMINI_PRO), SwitchTier::Provider);
    assert_eq!(code(&d, CODEX), Some(RejectCode::NotAuthorized));
    assert!(
        !d.explanation.reason.contains(CODEX),
        "{}",
        d.explanation.reason
    );
    // Rejected destinations do not change the comparability of the group.
    assert!(!d.explanation.reason.contains("limited confidence"));
}

#[test]
fn binding_digest_ignores_usage_cap() {
    let mut f = fixture();
    let before = binding_digest(&f.machine, &id(OPUS_B)).unwrap();
    f.cap("claude-b", 0.5, true);
    assert_eq!(binding_digest(&f.machine, &id(OPUS_B)).unwrap(), before);
    // The route identity itself still changes the digest.
    f.machine
        .bindings
        .get_mut(&id::<ProfileName>("claude-b"))
        .unwrap()
        .account_ref = Some(id("acct-z"));
    assert_ne!(binding_digest(&f.machine, &id(OPUS_B)).unwrap(), before);
}

#[test]
fn candidate_code_is_optional_on_the_wire() {
    let f = fixture();
    let d = f.run();
    let mut value = serde_json::to_value(&d.explanation).unwrap();
    for c in value["candidates"].as_array_mut().unwrap() {
        c.as_object_mut().unwrap().remove("code");
    }
    let old: RouteDecision = serde_json::from_value(value).unwrap();
    assert!(old.candidates.iter().all(|c| c.code.is_none()));
    let eligible = d
        .explanation
        .candidates
        .iter()
        .find(|c| c.eligible)
        .unwrap();
    assert!(serde_json::to_value(eligible)
        .unwrap()
        .get("code")
        .is_none());
}

#[test]
fn previous_band_comes_from_config_without_evidence() {
    let mut f = fixture();
    f.leave_unpooled_route();
    // The failed premium route has no usable probe, so no measured evidence.
    f.snapshot.status.remove(&id::<RouteId>(CLAUDE));
    f.cooldowns.extend([
        cool(
            ProviderKind::Codex,
            "personal-codex",
            BucketState::Exhausted,
        ),
        cool_until(
            ProviderKind::Google,
            "personal-google",
            Some("gemini-pro"),
            BucketState::Exhausted,
            None,
        ),
    ]);
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, GEMINI), Some(RejectCode::QualityBelowFloor));
    assert_eq!(code(&d, QWEN), Some(RejectCode::QualityBelowFloor));
    f.req.downgrade_authorized = true;
    f.expect(Some(GEMINI), SwitchTier::Provider);
}

#[test]
fn unresolved_previous_route_fails_closed() {
    let mut f = fixture();
    f.pools.clear();
    f.machine.account_pools.clear();
    f.previous = id("retired-route");
    f.task.route = Some(id("retired-route"));
    f.tried = BTreeSet::from([id("retired-route")]);
    let d = f.expect(None, SwitchTier::Provider);
    for r in [OPUS_B, OPUS_C, CLAUDE, CODEX, GEMINI_PRO, GEMINI] {
        assert_eq!(code(&d, r), Some(RejectCode::NotAuthorized), "{r}");
    }
    // The band is unknown, so the local economy route needs authorization.
    assert_eq!(code(&d, QWEN), Some(RejectCode::QualityBelowFloor));
    f.req.downgrade_authorized = true;
    f.expect(Some(QWEN), SwitchTier::Provider);
    f.resilience.allow_local_fallback = false;
    let d = f.expect(None, SwitchTier::Provider);
    assert_eq!(code(&d, QWEN), Some(RejectCode::NotAuthorized));
}

#[test]
fn out_of_range_usage_is_unknown() {
    for bad in [-5.0, 1.5, f64::NAN, f64::INFINITY] {
        let mut f = fixture();
        f.used("claude-b", Some(bad));
        f.used("claude-c", Some(0.9));
        // Unknown ranks below known headroom, never as huge headroom or at cap.
        f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
        f.cap("claude-b", 0.9, false);
        let d = f.run();
        assert_eq!(
            code(&d, OPUS_B),
            Some(RejectCode::CapUnenforceable),
            "{bad}"
        );
    }
}

type Outcome = (
    Option<RouteId>,
    SwitchTier,
    BTreeSet<(RouteId, Option<RejectCode>)>,
    String,
);

fn outcome(f: &F) -> Outcome {
    let d = f.run();
    let set = d
        .explanation
        .candidates
        .iter()
        .map(|c| (c.route.clone(), c.code))
        .collect();
    (d.selected, d.tier, set, d.explanation.reason)
}

fn route_count() -> usize {
    fixture().snapshot.status.len()
}

fn usage_value() -> impl Strategy<Value = Option<f64>> {
    prop_oneof![Just(None), Just(Some(0.5)), Just(Some(0.7))]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn failover_is_order_independent(
        routes in Just((0..route_count()).collect::<Vec<_>>()).prop_shuffle(),
        cools in Just((0..5usize).collect::<Vec<_>>()).prop_shuffle(),
        usage_order in Just((0..3usize).collect::<Vec<_>>()).prop_shuffle(),
        exhaust_pool in any::<bool>(),
        codex_cooled in any::<bool>(),
        c_capped in any::<bool>(),
        // Equal values tie pool headroom, exercising pool priority order.
        b_used in usage_value(),
        c_used in usage_value(),
        // Cost 1 ties Codex with the premium Gemini route: RouteId decides.
        codex_cost in prop_oneof![Just(1u32), Just(10u32)],
    ) {
        let records = [
            cool(ProviderKind::Claude, "acct-a", BucketState::Exhausted),
            cool(ProviderKind::Claude, "acct-b", if exhaust_pool { BucketState::Exhausted } else { BucketState::Healthy }),
            cool(ProviderKind::Codex, "personal-codex", if codex_cooled { BucketState::CoolingDown } else { BucketState::Healthy }),
            // Overlapping records for one bucket must not depend on order.
            cool(ProviderKind::Claude, "acct-a", BucketState::CoolingDown),
            cool(ProviderKind::Claude, "acct-c", if exhaust_pool { BucketState::CoolingDown } else { BucketState::Healthy }),
        ];
        let usage = [("claude-b", b_used), ("claude-c", c_used), ("codex-lab", Some(0.3))];
        let build = |order: Option<&[usize]>, cools: &[usize], uses: &[usize]| {
            let mut f = fixture_ordered(order);
            f.cooldowns = cools.iter().map(|i| records[*i].clone()).collect();
            for i in uses {
                let (p, u) = usage[*i];
                f.used(p, u);
            }
            if c_capped {
                f.cap("claude-c", 0.9, false);
            }
            f.machine
                .model_routes
                .get_mut(&id::<RouteId>(CODEX))
                .unwrap()
                .relative_cost = Some(codex_cost);
            f
        };
        let base = build(None, &[0, 1, 2, 3, 4], &[0, 1, 2]);
        let shuffled = build(Some(&routes), &cools, &usage_order);
        prop_assert_eq!(outcome(&base), outcome(&shuffled));
    }
}

#[test]
fn spend_overrun_rejects_metered_pool_member_and_selects_subscription() {
    // B is metered (verified price) and has the most headroom, so it wins
    // while spending is reconciled. An unreconciled overrun stops metered
    // routes only (ruling R31): B is rejected on budget and C, a
    // subscription member, is selected.
    let mut f = fixture();
    let b = f
        .machine
        .model_routes
        .get_mut(&id::<RouteId>(OPUS_B))
        .unwrap();
    b.billing_mode = BillingMode::Api;
    b.api_price = Some(ApiPrice {
        currency: Currency::usd(),
        input_micros_per_mtok: 1_000_000,
        output_micros_per_mtok: 2_000_000,
        as_of: "2026-12-01".into(),
        provenance: "fixture price".into(),
    });
    f.policy.limits.allowed_billing_modes.push(BillingMode::Api);
    f.policy.limits.max_estimated_api_usd_micros = 1_000_000;
    f.status(OPUS_B).binding = binding_digest(&f.machine, &id(OPUS_B)).unwrap();
    f.used("claude-b", Some(0.1));
    f.used("claude-c", Some(0.5));
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    f.snapshot.overrun = true;
    let d = f.expect(Some(OPUS_C), SwitchTier::PoolRoute);
    assert_eq!(code(&d, OPUS_B), Some(RejectCode::Budget));
}

/// Final review M2: pool-only rotation (resilience off, ruling R21) stays
/// on pool routes of the same model. Another model of the same account,
/// whose model-scoped bucket is healthy, is never a candidate.
#[test]
fn pool_only_rotation_never_switches_model() {
    const SONNET_A: &str = "sonnet-a";
    let mut f = fixture();
    f.machine.model_routes.insert(
        id(SONNET_A),
        RouteConfig {
            capabilities: [ModelCapability::Edit].into_iter().collect(),
            context_limit: Some(8192),
            ..route("claude-a", "claude-sonnet", QualityTier::Premium, 1)
        },
    );
    let mut status = f.snapshot.status[&id::<RouteId>(OPUS_A)].clone();
    status.binding = binding_digest(&f.machine, &id(SONNET_A)).unwrap();
    f.snapshot.status.insert(id(SONNET_A), status);
    f.policy.limits.allowed_routes.push(id(SONNET_A));
    f.policy
        .routing
        .as_mut()
        .unwrap()
        .allowed_routes
        .push(id(SONNET_A));
    if let RouteSelection::Auto { candidates } = &mut f
        .policy
        .roles
        .get_mut(&id::<RoleName>("worker"))
        .unwrap()
        .selection
    {
        candidates.push(id(SONNET_A));
    }
    // Only the opus model of account a ran out.
    f.cooldowns = vec![cool_until(
        ProviderKind::Claude,
        "acct-a",
        Some("claude-opus"),
        BucketState::Exhausted,
        Some(hour()),
    )];
    f.resilience = ResiliencePolicy {
        enabled: false,
        allow_cross_provider: false,
        allow_local_fallback: false,
        ..Default::default()
    };
    // A pool member on the same model is chosen.
    f.expect(Some(OPUS_B), SwitchTier::PoolRoute);
    // Whole pool exhausted: no model switch on account a, nothing else.
    f.cooldowns.extend([
        cool(ProviderKind::Claude, "acct-b", BucketState::Exhausted),
        cool(ProviderKind::Claude, "acct-c", BucketState::Exhausted),
    ]);
    let d = f.expect(None, SwitchTier::PoolRoute);
    assert_eq!(code(&d, SONNET_A), Some(RejectCode::NotAuthorized));
    // With resilience on, the same-account route of another model is an
    // eligible fallback again (tier 3).
    f.resilience.enabled = true;
    let d = f.run();
    assert_eq!(code(&d, SONNET_A), None, "{:#?}", d.explanation);
}
