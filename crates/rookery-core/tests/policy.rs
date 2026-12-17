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
        .check_data_destination(ProviderKind::Local)
        .is_allowed());
    for cloud in [
        ProviderKind::Claude,
        ProviderKind::Codex,
        ProviderKind::Google,
    ] {
        assert_eq!(
            denied(engine.check_data_destination(cloud)),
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
