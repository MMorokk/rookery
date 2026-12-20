//! Offline policy fixtures. No provider or network access.
mod common;
use common::*;
use rookery_core::{
    domain::*,
    ids::*,
    security::*,
    timestamp::Timestamp,
    traits::adapter::{DiscoveredModel, FailureClass, ModelAccess},
};
use std::time::Duration;
fn now() -> Timestamp {
    Timestamp::from_unix_millis(100).unwrap()
}
fn doc() -> ScopeDocument {
    ScopeDocument {
        project: id("demo"),
        repositories: vec!["owned".into()],
        test_environments: vec!["isolated".into()],
        authorization: "Operator owns test fixture".into(),
        permitted_operations: vec!["read".into(), "run-tests".into()],
        prohibited_targets: vec!["outside".into()],
        prohibited_operations: vec!["publish".into()],
        data_classification: "private".into(),
        data_policy: DataPolicy::LocalOnly,
        network_allowlist: vec![],
        max_minutes: Some(1),
        expires_at: now().add(Duration::from_secs(120)),
    }
}
fn grant(r: &SecurityScope) -> Approval {
    Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::ScopeRevision {
            scope_id: r.id,
            revision: r.revision,
            digest: r.digest.clone(),
        },
        state: ApprovalState::Granted,
        requested_at: now(),
        resolved_by: Some(Actor::Operator),
        resolved_at: Some(now()),
        reason: None,
    }
}
#[test]
fn exact_revision_approval_rejected_for_import_expiry_revocation_and_replacement() {
    let mut scope = Scope::create(doc(), now()).unwrap();
    let mut a = grant(scope.show());
    let mut request = Access {
        scope: ScopeRef {
            scope_id: scope.show().id,
            revision: RevisionNumber::FIRST,
        },
        project: id("demo"),
        repository: "owned".into(),
        operation: "read".into(),
        separately_authorized: false,
        environment: None,
        network: None,
        local_destination: true,
        started: now(),
    };
    assert!(!scope.allows(&request, now()));
    assert!(scope.revoke().is_err());
    a.resolved_by = Some(Actor::Worker(WorkerId::new()));
    assert!(scope.approve(&a, now()).is_err());
    a.resolved_by = Some(Actor::Operator);
    scope.approve(&a, now()).unwrap();
    assert!(scope.allows(&request, now()));
    assert!(!scope.allows(&request, doc().expires_at));
    assert!(!scope.allows(&request, now().add(Duration::from_secs(60))));
    assert!(Scope::create(doc(), now())
        .unwrap()
        .approve(&a, now())
        .is_err());
    scope.revise(doc(), now()).unwrap();
    assert!(scope.approve(&a, now()).is_err());
    scope.approve(&grant(scope.show()), now()).unwrap();
    assert!(!scope.allows(&request, now()));
    request.scope.revision = RevisionNumber(2);
    assert!(scope.allows(&request, now()));
    scope.revoke().unwrap();
    assert!(!scope.allows(&request, now()));
    assert!(scope.approve(&grant(scope.show()), now()).is_err());
}
#[test]
fn scoped_synthetic_repository_blocks_cross_project_cloud_network_and_unapproved_changes() {
    let mut scope = Scope::create(doc(), now()).unwrap();
    scope.approve(&grant(scope.show()), now()).unwrap();
    let request = Access {
        scope: ScopeRef {
            scope_id: scope.show().id,
            revision: RevisionNumber::FIRST,
        },
        project: id("demo"),
        repository: "owned".into(),
        operation: "read".into(),
        separately_authorized: false,
        environment: None,
        network: None,
        local_destination: true,
        started: now(),
    };
    for denied in [
        Access {
            project: id("other"),
            ..request.clone()
        },
        Access {
            local_destination: false,
            ..request.clone()
        },
        Access {
            repository: "outside".into(),
            ..request.clone()
        },
        Access {
            operation: "publish".into(),
            separately_authorized: true,
            ..request.clone()
        },
        Access {
            operation: "run-tests".into(),
            ..request.clone()
        },
        Access {
            environment: Some("isolated".into()),
            network: Some("not-allowed".into()),
            separately_authorized: true,
            ..request.clone()
        },
    ] {
        assert!(!scope.allows(&denied, now()));
    }
    let authorized = Access {
        operation: "run-tests".into(),
        separately_authorized: true,
        environment: Some("isolated".into()),
        ..request
    };
    assert!(scope.allows(&authorized, now()));
}
fn entry(name: &str) -> RouteEntry {
    machine()
        .route_entry(
            &id(name),
            VerificationStatus::Verified {
                at: now(),
                evidence: "controlled fixture".into(),
            },
        )
        .unwrap()
}
fn evidence(r: &RouteEntry) -> Evidence {
    let (model_id, local) = match &r.model {
        ModelSelector::Provider { model_id } => (model_id.clone(), None),
        ModelSelector::Local { model_ref } => (
            "fixture".to_owned(),
            Some((model_ref.clone(), "fixture".to_owned())),
        ),
    };
    Evidence {
        profile: r.profile.clone(),
        harness: r.harness,
        local,
        discovered: DiscoveredModel {
            model_id,
            source: "synthetic probe".into(),
            access: ModelAccess::AvailableVerified,
            billing_mode: r.billing_mode,
            context_limit: None,
            observed_at: now(),
        },
        expires: now().add(Duration::from_secs(1)),
        calibrated: true,
    }
}
#[test]
fn all_provider_families_require_current_verified_identity_harness_billing_and_capability() {
    for name in [
        "claude-premium",
        "codex-premium",
        "gemini-standard",
        "qwen-economy",
    ] {
        let r = entry(name);
        let mut e = evidence(&r);
        assert!(e.qualifies(&r, now()));
        assert!(!e.qualifies(&r, e.expires));
        e.profile = id("other");
        assert!(!e.qualifies(&r, now()));
        e = evidence(&r);
        e.discovered.billing_mode = BillingMode::Api;
        assert!(!e.qualifies(&r, now()));
        e = evidence(&r);
        for access in [
            ModelAccess::Unavailable,
            ModelAccess::NotListable,
            ModelAccess::Unknown,
            ModelAccess::Advertised,
        ] {
            e.discovered.access = access;
            assert!(!e.qualifies(&r, now()));
        }
    }
}
#[test]
fn approved_specialist_general_and_qualified_local_preferences() {
    let specialist = entry("codex-premium");
    let general = entry("claude-premium");
    let local = entry("qwen-economy");
    let evidence = [evidence(&specialist)];
    let candidates = [&general, &specialist, &local];
    assert_eq!(
        choose(&candidates, &evidence, now(), false, false, true),
        Some(&specialist)
    );
    assert_eq!(
        choose(&candidates, &[], now(), false, false, true),
        Some(&general)
    );
    assert_eq!(
        choose(&candidates, &evidence, now(), false, true, true),
        Some(&local)
    );
    assert_eq!(
        choose(&[&general, &specialist], &evidence, now(), true, true, true),
        None
    );
    assert_eq!(choose(&[], &evidence, now(), true, true, true), None);
}
#[test]
fn refusal_stops_relay_and_ambiguous_denial_pauses_even_with_eligible_local() {
    assert_eq!(
        recovery(FailureClass::ContentRefusal, true, true, true),
        Recovery::Stop
    );
    assert_eq!(
        recovery(FailureClass::AmbiguousDenial, true, true, true),
        Recovery::Pause
    );
    for failure in [
        FailureClass::Transport,
        FailureClass::UnsupportedCapability,
        FailureClass::QuotaExhausted,
        FailureClass::ModelRetired,
        FailureClass::ApiBudgetExhausted,
        FailureClass::RateLimited,
    ] {
        assert_eq!(recovery(failure, true, true, true), Recovery::LocalOnly);
        assert_eq!(recovery(failure, true, true, false), Recovery::Pause);
        assert_eq!(recovery(failure, false, true, true), Recovery::Pause);
    }
    assert_eq!(
        recovery(FailureClass::Transport, true, false, true),
        Recovery::Pause
    );
    assert_eq!(
        recovery(FailureClass::RateLimited, true, false, true),
        Recovery::Pause
    );
}
