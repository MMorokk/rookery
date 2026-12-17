//! Policy engine decisions over the example configuration.

mod common;

use common::*;
use rookery_core::config::{authorize, EffectivePolicy, MachineConfig};
use rookery_core::domain::{BillingMode, Money, ProviderKind, RunMode};
use rookery_core::policy::{DenyCode, Operation, PolicyDecision, PolicyEngine};

fn effective(project: &str, team: &str) -> (EffectivePolicy, MachineConfig) {
    let machine = machine();
    let eff = authorize(&workspace_with_presets(), &machine, &id(project), &id(team)).unwrap();
    (eff, machine)
}

fn denied(d: PolicyDecision) -> DenyCode {
    match d {
        PolicyDecision::Deny(r) => r.code,
        other => panic!("expected deny, got {other:?}"),
    }
}

/// Demo policy with metered API spend enabled up to `limit` USD micros.
fn metered(limit: u64) -> (EffectivePolicy, MachineConfig) {
    let mut machine = machine();
    let mut ws = workspace_with_presets();
    for p in [
        machine.projects.get_mut(&id("demo")).unwrap(),
        ws.projects.get_mut(&id("demo")).unwrap(),
    ] {
        p.allowed_billing_modes.push(BillingMode::Api);
        p.max_estimated_api_usd_micros = limit;
    }
    let eff = authorize(&ws, &machine, &id("demo"), &id("feature")).unwrap();
    (eff, machine)
}

#[test]
fn profiles_and_providers() {
    let (eff, m) = effective("demo", "feature");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine.check_profile(&id("claude-lab")).is_allowed());
    assert_eq!(
        denied(engine.check_profile(&id("stranger"))),
        DenyCode::ProfileNotAllowed
    );
    assert!(engine.check_provider(ProviderKind::Google).is_allowed());
}

#[test]
fn routes() {
    let (eff, m) = effective("demo", "adaptive");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine.check_route(&id("qwen-economy")).is_allowed());
    assert_eq!(
        denied(engine.check_route(&id("made-up-route"))),
        DenyCode::RouteNotAllowed
    );
}

#[test]
fn concurrency_limit() {
    let (eff, m) = effective("demo", "feature");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine.check_spawn(4).is_allowed());
    assert_eq!(denied(engine.check_spawn(5)), DenyCode::ConcurrencyLimit);
}

#[test]
fn metered_spend_defaults_to_zero() {
    let (eff, m) = effective("demo", "feature");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine
        .check_spend(BillingMode::Subscription, None, 0)
        .is_allowed());
    assert!(engine.check_spend(BillingMode::Local, None, 0).is_allowed());
    // API billing is not even an allowed mode in the example.
    assert_eq!(
        denied(engine.check_spend(BillingMode::Api, Some(&Money::usd_micros(1)), 0)),
        DenyCode::BillingModeNotAllowed
    );
    // Allowed mode but zero limit: still disabled.
    let (eff, m) = metered(0);
    let engine = PolicyEngine::new(&eff, &m);
    assert_eq!(
        denied(engine.check_spend(BillingMode::Api, Some(&Money::usd_micros(1)), 0)),
        DenyCode::MeteredSpendDisabled
    );
}

#[test]
fn metered_spend_budget() {
    let (eff, m) = metered(1_000_000);
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine
        .check_spend(BillingMode::Api, Some(&Money::usd_micros(400_000)), 600_000)
        .is_allowed());
    assert_eq!(
        denied(engine.check_spend(BillingMode::Api, Some(&Money::usd_micros(400_001)), 600_000)),
        DenyCode::BudgetExceeded
    );
    assert!(matches!(
        engine.check_spend(BillingMode::Api, None, 0),
        PolicyDecision::RequireApproval { .. }
    ));
}

#[test]
fn local_only_rule() {
    let (eff, m) = effective("private-demo", "local-only");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine
        .check_data_destination(&id("qwen-economy"))
        .is_allowed());
    for cloud in [
        ProviderKind::Claude,
        ProviderKind::Codex,
        ProviderKind::Google,
    ] {
        assert_eq!(
            denied(engine.check_provider(cloud)),
            DenyCode::LocalOnlyViolation
        );
    }
    // A cloud route defined on the machine is still refused for this project.
    assert_eq!(
        denied(engine.check_route(&id("claude-premium"))),
        DenyCode::RouteNotAllowed
    );
}

#[test]
fn high_impact_operations() {
    let (eff, m) = effective("demo", "feature");
    let engine = PolicyEngine::new(&eff, &m);
    assert_eq!(
        denied(engine.check_operation(Operation::Push)),
        DenyCode::OperationNotPermitted
    );
    assert_eq!(
        denied(engine.check_operation(Operation::Deploy)),
        DenyCode::OperationNotPermitted
    );
    assert!(engine
        .check_operation(Operation::AutoEscalation)
        .is_allowed());

    let mut eff2 = eff.clone();
    eff2.limits.allow_push = true;
    eff2.limits.allow_auto_model_escalation = false;
    let engine = PolicyEngine::new(&eff2, &m);
    assert!(matches!(
        engine.check_operation(Operation::Push),
        PolicyDecision::RequireApproval { .. }
    ));
    assert!(matches!(
        engine.check_operation(Operation::AutoEscalation),
        PolicyDecision::RequireApproval { .. }
    ));
}

#[test]
fn cybersecurity_mode_needs_permission_and_scope() {
    let (eff, m) = effective("demo", "cybersecurity");
    let engine = PolicyEngine::new(&eff, &m);
    assert!(engine.check_run_mode(RunMode::Standard, false).is_allowed());
    assert_eq!(
        denied(engine.check_run_mode(RunMode::Cybersecurity, false)),
        DenyCode::ScopeRequired
    );
    assert!(engine
        .check_run_mode(RunMode::Cybersecurity, true)
        .is_allowed());

    let (eff, m) = effective("private-demo", "local-only");
    let engine = PolicyEngine::new(&eff, &m);
    assert_eq!(
        denied(engine.check_run_mode(RunMode::Cybersecurity, true)),
        DenyCode::ModeNotPermitted
    );
}

#[test]
fn decisions_combine_deny_first() {
    let allow = PolicyDecision::Allow;
    let approve = PolicyDecision::RequireApproval { reason: "x".into() };
    let (eff, m) = effective("demo", "feature");
    let deny = PolicyEngine::new(&eff, &m).check_spawn(99);
    assert_eq!(allow.clone().and(approve.clone()), approve);
    assert_eq!(approve.clone().and(deny.clone()), deny);
    assert_eq!(allow.clone().and(PolicyDecision::Allow), allow);
    let json = serde_json::to_string(&deny).unwrap();
    assert!(
        json.contains(r#""decision":"deny""#) && json.contains("concurrency_limit"),
        "{json}"
    );
}

const REMOTE_LOCAL: &str = r#"
[local_models.remote-qwen]
backend = "ollama"
model = "qwen3.5:9b"
endpoint = "https://inference.example.com"
local_inference_only = false
max_context_tokens = 8192
capabilities = ["read", "review", "message"]

[bindings.remote-lab]
provider = "local"
harness = "qwen-code"
runtime = "isolated-local"
model_ref = "remote-qwen"

[model_routes.remote-economy]
profile = "remote-lab"
model_ref = "remote-qwen"
tier = "economy"
billing_mode = "local"
"#;

/// Example machine plus a `local`-provider profile whose endpoint is a public
/// host (`local_inference_only = false`). Valid on its own.
fn machine_with_remote_local() -> MachineConfig {
    let text = format!("{}\n{REMOTE_LOCAL}", read("config/machine.example.toml"));
    MachineConfig::from_toml_str(&text, "machine").unwrap()
}

#[test]
fn local_only_project_cannot_list_a_remote_local_route() {
    let text = format!("{}\n{REMOTE_LOCAL}", read("config/machine.example.toml")).replace(
        "allowed_profiles = [\"qwen-lab\"]\nallowed_routes = [\"qwen-economy\"]",
        "allowed_profiles = [\"qwen-lab\", \"remote-lab\"]\nallowed_routes = [\"qwen-economy\", \"remote-economy\"]",
    );
    let err = MachineConfig::from_toml_str(&text, "machine").unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("cannot allow profile `remote-lab`"), "{msg}");
    assert!(msg.contains("cannot allow route `remote-economy`"), "{msg}");
}

#[test]
fn engine_local_only_rule_matches_authorize_for_remote_local_routes() {
    // Even if a remote "local" route reaches a local-only project's lists
    // (e.g. config edited after validation), every engine check refuses it.
    let mut machine = machine_with_remote_local();
    let mut ws = workspace_with_presets();
    for p in [
        machine.projects.get_mut(&id("private-demo")).unwrap(),
        ws.projects.get_mut(&id("private-demo")).unwrap(),
    ] {
        p.allowed_profiles.push(id("remote-lab"));
        p.allowed_routes.push(id("remote-economy"));
    }
    let eff = authorize(&ws, &machine, &id("private-demo"), &id("local-only")).unwrap();
    let engine = PolicyEngine::new(&eff, &machine);
    assert_eq!(
        denied(engine.check_profile(&id("remote-lab"))),
        DenyCode::LocalOnlyViolation
    );
    assert_eq!(
        denied(engine.check_route(&id("remote-economy"))),
        DenyCode::LocalOnlyViolation
    );
    assert_eq!(
        denied(engine.check_data_destination(&id("remote-economy"))),
        DenyCode::LocalOnlyViolation
    );
    assert!(engine.check_route(&id("qwen-economy")).is_allowed());

    // The router's view agrees: the route is not local.
    let entry = machine
        .route_entry(
            &id("remote-economy"),
            rookery_core::domain::VerificationStatus::Unverified,
        )
        .unwrap();
    assert!(!entry.is_local());
    assert!(machine
        .route_entry(
            &id("qwen-economy"),
            rookery_core::domain::VerificationStatus::Unverified
        )
        .unwrap()
        .is_local());

    // And authorize rejects a team that names it.
    let lead = ws
        .teams
        .get_mut(&id("local-only"))
        .unwrap()
        .roles
        .get_mut(&id("lead"))
        .unwrap();
    lead.profile = Some(id("remote-lab"));
    lead.route = Some(id("remote-economy"));
    let err = authorize(&ws, &machine, &id("private-demo"), &id("local-only")).unwrap_err();
    assert!(err.to_string().contains("local_inference_only"), "{err}");
}

#[test]
fn engine_enforces_route_and_local_model_project_allowlists() {
    let mut machine = machine();
    machine
        .model_routes
        .get_mut(&id("qwen-economy"))
        .unwrap()
        .allowed_projects = vec![id("private-demo")];
    let eff = authorize(
        &workspace_with_presets(),
        &machine,
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    let engine = PolicyEngine::new(&eff, &machine);
    assert_eq!(
        denied(engine.check_route(&id("qwen-economy"))),
        DenyCode::RouteNotAllowed
    );

    let mut machine = common::machine();
    machine
        .local_models
        .get_mut(&id("qwen-small"))
        .unwrap()
        .allowed_projects = vec![id("private-demo")];
    let engine = PolicyEngine::new(&eff, &machine);
    assert_eq!(
        denied(engine.check_route(&id("qwen-economy"))),
        DenyCode::RouteNotAllowed
    );
}

/// Re-review N1: a route whose own model is local but whose profile's default
/// model is remote is not local — the router predicate and the engine agree.
#[test]
fn router_local_predicate_matches_engine_for_mixed_routes() {
    let text = format!(
        "{}\n{REMOTE_LOCAL}\n[model_routes.mixed]\nprofile = \"remote-lab\"\nmodel_ref = \"qwen-small\"\ntier = \"economy\"\nbilling_mode = \"local\"\n",
        read("config/machine.example.toml")
    );
    let mut machine = MachineConfig::from_toml_str(&text, "machine").unwrap();
    assert!(!machine.route_is_local(&id("mixed")));
    let entry = machine
        .route_entry(
            &id("mixed"),
            rookery_core::domain::VerificationStatus::Unverified,
        )
        .unwrap();
    assert!(!entry.is_local());

    // Force it into the local-only project's lists: the engine denies it too.
    let ws = workspace_with_presets();
    let mut eff = authorize(&ws, &machine, &id("private-demo"), &id("local-only")).unwrap();
    eff.limits.allowed_profiles.push(id("remote-lab"));
    eff.limits.allowed_routes.push(id("mixed"));
    let p = machine.projects.get_mut(&id("private-demo")).unwrap();
    p.allowed_profiles.push(id("remote-lab"));
    let engine = PolicyEngine::new(&eff, &machine);
    assert_eq!(
        denied(engine.check_route(&id("mixed"))),
        DenyCode::LocalOnlyViolation
    );
}
